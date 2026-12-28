# Dependency checksums

`checksums.sha256` lists the expected SHA-256 of every file Maven downloads for this build: dependencies, plugins and
their POMs. Maven compares each file with the list and fails the build when a file differs or is not listed. The settings
are in [`../maven.config`](../maven.config), which also makes Maven retry for longer when Maven Central limits the CI jobs
(HTTP 429).

After changing a dependency or plugin version, record the new files with JDK 17:

```bash
./mvnw package -Dtest=StringUtilsTest -Dsurefire.failIfNoSpecifiedTests=false -Daether.artifactResolver.postProcessor.trustedChecksums.record=true
```

Add `-Pgraalvm` or `-Pjmh` when the change affects those profiles. The deploy plugin is only used in
[`bz-publish.yml`](../../.github/workflows/bz-publish.yml): after changing its version there, run that command with the
same `record` option.

Then review the diff before committing. Recording keeps the lines of old versions and replaces a hash that no longer
matches without a warning, so the diff should only add lines. A removed line means that a file we already used has
changed: do not commit it, and find out why first.

## Release versions

Maven also compares the modules of this build with the list when another module depends on them, unless their version is
a snapshot. The driver can't be in the list, so a release version would fail in `test-native-image`, which depends on it.
That is why only `-Pgraalvm` builds that module, and why its
[workflow](../../.github/workflows/ci-graalvm-tests.yml) builds a release version as a snapshot.
