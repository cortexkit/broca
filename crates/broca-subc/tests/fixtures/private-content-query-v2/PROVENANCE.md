# private_content.query v2 vectors

Copied byte for byte from Cerebellum commit `400f1f4e3`, directory
`private-content-query-v2`. Each request names its scope as the daemon's own
`{owner, ref, scope_epoch}` scope-parent object instead of a bare ref.

- `success-marked.json`: a prefrontal head that read a signed-in site.
- `success-unmarked.json`: a Basal flow that read nothing.
- `unknown-field.json`: a request carrying an extra `owner` parameter, refused.
- `unknown-owner.json`: another owner naming the marked head's ref and epoch;
  Cerebellum answers marked with all three source kinds rather than the head's.

`SHA256SUMS` lists the copied files with the digests Cerebellum published for
them. The upstream README is not copied. None of these vectors names a parent
scope. broca-subc's `private_content` tests check the digests first, then
compare the request bodies broca serializes, and decode each reply body.
