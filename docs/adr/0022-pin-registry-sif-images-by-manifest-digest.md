# Pin native SIF images in registries by manifest digest

Task packages can publish a native SIF and identify its release with an immutable
registry manifest digest. An `oras://` Image reference must include that SHA-256
digest so a workflow can recover the same published SIF after a cache miss.
An optional tag can label the reference. The digest selects the manifest to pull.
A separate SIF file checksum is optional publisher metadata.

This extends the initial anonymous Docker scope in
[ADR 0002](0002-acquire-image-dependencies-during-planning.md).
Apptainer handles public and private pulls for both transports using its
frontend configuration. Docker references still accept tags under
[ADR 0003](0003-pull-registry-images-only-when-missing.md).
Both transports use the per-user [Image cache](0004-share-acquired-images-across-workflows.md)
and the ordinary [Image dependency checks](0005-treat-images-as-implicit-external-inputs.md).
