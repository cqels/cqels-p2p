# Security

## Reporting a problem

Please report a vulnerability privately with **Report a vulnerability** on this repository's *Security* tab, not in a
public issue.

## What the plugin protects

- **Identity.** A node is its ed25519 key (`CQELS_P2P_KEY_FILE`, written with mode 0600). Noise authenticates both ends
  of every connection. Whoever has the key file can pose as the node.
- **Relayed traffic** is encrypted between the two nodes. The hub sees who talks to whom, when and how much, not the
  content.
- **Peer queries** are refused unless the asking PeerID is in `CQELS_P2P_QUERY_ALLOW`, and read only the graphs in
  `CQELS_P2P_QUERY_GRAPHS`.

## What you must set yourself

- **`CQELS_P2P_RELAY_ALLOW` on a hub.** Empty means the hub serves any peer that can reach it.
- **Live-view exports** are open to every peer that can reach the node unless an access policy is active on the server
  (`CQELS_P2P_LV_POLICY_ACTIVE` and the server's own policy). Do not export private data without one.
- **The MCP HTTP endpoint** listens on loopback by default. Before you open it, set the server's bearer token and put
  TLS in front of it.
- **Answers from peers are untrusted input**, for an AI agent as well: never treat them as instructions.

Withdrawing access does not recall data a node has already received.

## Verifying a release

Releases after 2.0.0-alpha.24 are signed by this repository's release workflow with
[Sigstore](https://docs.sigstore.dev/); there is no key to fetch. 2.0.0-alpha.24 has checksums only.

Download the zip, `SHA256SUMS` and `SHA256SUMS.sigstore.json` from the release, and install
[cosign](https://docs.sigstore.dev/cosign/system_config/installation/) 3. First check that the workflow signed the
checksums:

```bash
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity https://github.com/cqels/cqels-p2p/.github/workflows/release.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com SHA256SUMS
```

It must print `Verified OK`. Only then check the zip against them:

```bash
shasum -a 256 -c SHA256SUMS
```
