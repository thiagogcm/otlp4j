package dev.nthings.otlp4j.transport.internal.client;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.timeout.IdleStateEvent;
import java.nio.channels.ClosedChannelException;
import org.jspecify.annotations.Nullable;

/// One connection of an [HttpWire], which carries one request at a time. All of its state belongs to the
/// connection's event loop. A connection that is to be closed does not go back to the pool, which would
/// hand it out until the close is done.
final class PooledConnection extends SimpleChannelInboundHandler<FullHttpResponse> {

    private final HttpWire wire;
    private ChannelHandlerContext ctx;
    private @Nullable HttpExchange current;
    private boolean sent;
    private boolean closing;

    PooledConnection(HttpWire wire) {
        this.wire = wire;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        this.ctx = ctx;
    }

    /// Sends the request of `exchange` over this connection, which the pool has handed out for it.
    void carry(HttpExchange exchange) {
        if (exchange.outcome().isDone()) {
            wire.release(ctx.channel());
            return;
        }
        if (closing) {
            // It went idle, or the endpoint closed it, just as the pool handed it out.
            wire.dispatch(exchange);
            return;
        }
        current = exchange;
        sent = false;
        ctx.writeAndFlush(exchange.message()).addListener(written -> {
            if (!written.isSuccess()) {
                fail(exchange, written.cause());
            } else if (exchange == current) {
                sent = true;
            }
        });
        // An attempt that times out or is cancelled leaves a response nobody waits for, so its connection
        // cannot be used again.
        exchange.outcome().whenComplete((_, _) -> {
            if (ctx.executor().inEventLoop()) {
                fail(exchange, new ClosedChannelException());
            } else {
                ctx.executor().execute(() -> fail(exchange, new ClosedChannelException()));
            }
        });
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse response) {
        var exchange = current;
        if (exchange == null) {
            close();
        } else if (response.decoderResult().isFailure()) {
            fail(exchange, response.decoderResult().cause());
        } else if (response.status().codeClass() != HttpStatusClass.INFORMATIONAL) {
            current = null;
            var outcome = exchange.read(response);
            // An endpoint may answer before it has read the whole request, and then not read on.
            if (HttpUtil.isKeepAlive(response) && sent) {
                wire.release(ctx.channel());
            } else {
                close();
            }
            exchange.outcome().complete(outcome);
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
        if (event instanceof IdleStateEvent && current == null) {
            close();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        closing = true;
        if (current != null) {
            fail(current, new ClosedChannelException());
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (current != null) {
            fail(current, cause);
        } else {
            close();
        }
    }

    /// Ends `exchange` and its connection, unless the exchange has ended already.
    private void fail(HttpExchange exchange, Throwable cause) {
        if (exchange == current) {
            current = null;
            close();
            exchange.fail(cause);
        }
    }

    private void close() {
        closing = true;
        ctx.close();
    }
}
