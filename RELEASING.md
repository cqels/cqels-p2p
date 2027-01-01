# Releasing

The version is the CQELS engine version, which is the parent version in `pom.xml`. Release after the engine: the
workflow needs the engine's Maven artifacts and the server jar on the CQELS4J release.

1. In one pull request, set the version in `pom.xml` and `README.md`, add a row to `COMPATIBILITY.md`, and
   add the section `## <version>` to `CHANGELOG.md`. That section becomes the release notes.
2. After the merge, run the **release** workflow on `main` (*Actions* tab, *Run workflow*). It takes about 40 minutes:
   it runs all tests, runs the two-node example from the finished zip with the released server jar, signs the checksums
   and creates a **draft** release.
3. Read the draft on the releases page and verify its files as [SECURITY.md](SECURITY.md#verifying-a-release) says.
4. Publish the draft. That creates the tag `v<version>` on the commit the workflow built.

To start again, delete the draft and run the workflow again. Each run that signs leaves a permanent public entry in
Sigstore's transparency log, with the repository, workflow and commit, also if the draft is never published.
