# image.resolve v2 vectors

Copied byte for byte from Cerebellum commit `400f1f4e3`, directory
`image-resolve-v2`. Each request names its scope as the daemon's own
`{owner, ref, scope_epoch}` scope-parent object instead of a bare ref.

- `success.json`, `success.bin`: a handle resolving under a prefrontal head;
  `success.bin` is the binary reply body (unchanged from v1).
- `image-unavailable.json`: a handle outside the named scope, refused.
- `unknown-field.json`: a request carrying an extra `owner` parameter, refused.

`SHA256SUMS` lists the copied files with the digests Cerebellum published for
them. The upstream README is not copied. broca-subc's `private_content` tests
check the digests first, then compare the request bodies broca serializes, and
decode each reply body.
