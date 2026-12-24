package dev.nthings.otlp4j.model;

import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/// A batch of profiles, grouped by [Resource] and then by [InstrumentationScope].
///
/// Experimental: profiles are still `v1development` in OTLP, so this type may change in any release.
public record ProfilesData(List<ResourceProfiles> resourceProfiles) implements SignalData {

    public ProfilesData {
        resourceProfiles = List.copyOf(resourceProfiles);
    }

    /// Wraps `profiles` under one `resource` and `scope`.
    public static ProfilesData of(Resource resource, InstrumentationScope scope, List<Profile> profiles) {
        return new ProfilesData(
                List.of(new ResourceProfiles(resource, "", List.of(new ScopeProfiles(scope, "", profiles)))));
    }

    /// Wraps `profiles` under one `resource` and `scope`.
    public static ProfilesData of(Resource resource, InstrumentationScope scope, Profile... profiles) {
        return of(resource, scope, List.of(profiles));
    }

    /// All profiles in the batch, as a new list. [#forEachProfile] visits them without allocating one.
    public List<Profile> profiles() {
        return resourceProfiles.stream()
                .flatMap(rp -> rp.scopeProfiles().stream())
                .flatMap(sp -> sp.profiles().stream())
                .toList();
    }

    public void forEachProfile(Consumer<? super Profile> action) {
        Objects.requireNonNull(action, "action");
        for (var resource : resourceProfiles) {
            for (var scope : resource.scopeProfiles()) {
                for (var profile : scope.profiles()) {
                    action.accept(profile);
                }
            }
        }
    }

    public int profileCount() {
        var count = 0;
        for (var resource : resourceProfiles) {
            for (var scope : resource.scopeProfiles()) {
                count += scope.profiles().size();
            }
        }
        return count;
    }

    @Override
    public long itemCount() {
        return profileCount();
    }

    /// Replaces every resource with `mapper`'s result, which must be non-null.
    public ProfilesData mapResources(UnaryOperator<Resource> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceProfiles(Rewrites.map(resourceProfiles, group -> group.withResource(
                Objects.requireNonNull(mapper.apply(group.resource()), "mapper returned null"))));
    }

    /// Keeps only the groups whose resource `keep` accepts. The profiles of a rejected resource go with it.
    public ProfilesData filterResources(Predicate<? super Resource> keep) {
        Objects.requireNonNull(keep, "keep");
        return withResourceProfiles(Rewrites.filter(resourceProfiles, group -> keep.test(group.resource())));
    }

    /// Replaces every profile with `mapper`'s result, which must be non-null.
    public ProfilesData mapProfiles(UnaryOperator<Profile> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceProfiles(Rewrites.map(resourceProfiles, resource -> resource.withScopeProfiles(
                Rewrites.map(resource.scopeProfiles(), scope -> scope.withProfiles(
                        Rewrites.map(scope.profiles(), mapper))))));
    }

    /// Keeps only the profiles that `keep` accepts, and removes the groups that this leaves empty.
    public ProfilesData filterProfiles(Predicate<? super Profile> keep) {
        Objects.requireNonNull(keep, "keep");
        return withResourceProfiles(Rewrites.prune(
                resourceProfiles,
                resource -> resource.withScopeProfiles(Rewrites.prune(
                        resource.scopeProfiles(),
                        scope -> scope.withProfiles(Rewrites.filter(scope.profiles(), keep)),
                        scope -> scope.profiles().isEmpty())),
                resource -> resource.scopeProfiles().stream().allMatch(scope -> scope.profiles().isEmpty())));
    }

    private ProfilesData withResourceProfiles(List<ResourceProfiles> replacement) {
        return replacement == resourceProfiles ? this : new ProfilesData(replacement);
    }

    /// The profiles of one resource.
    public record ResourceProfiles(
            Resource resource, String schemaUrl, List<ScopeProfiles> scopeProfiles) {
        public ResourceProfiles {
            scopeProfiles = List.copyOf(scopeProfiles);
        }

        ResourceProfiles withResource(Resource replacement) {
            return replacement == resource ? this : new ResourceProfiles(replacement, schemaUrl, scopeProfiles);
        }

        ResourceProfiles withScopeProfiles(List<ScopeProfiles> replacement) {
            return replacement == scopeProfiles ? this : new ResourceProfiles(resource, schemaUrl, replacement);
        }
    }

    /// The profiles of one instrumentation scope.
    public record ScopeProfiles(
            InstrumentationScope scope, String schemaUrl, List<Profile> profiles) {
        public ScopeProfiles {
            profiles = List.copyOf(profiles);
        }

        ScopeProfiles withProfiles(List<Profile> replacement) {
            return replacement == profiles ? this : new ScopeProfiles(scope, schemaUrl, replacement);
        }
    }
}
