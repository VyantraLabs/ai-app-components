# Release 0.5.6

Minimum key sizes: HS256 secrets of at least 32 bytes and RSA keys of at least 2048 bits, refused otherwise (issuer at construction, OAuth client assertion at signing). Dev token secret lengthened to `dev-token-secret-change-me-0123456789` everywhere. OpenSSF answer sheet consolidated. See `CHANGELOG.md`.

Not verified before the tag: the kind and Compose stacks with the new dev secret (Centrifugo and issuer must agree on it).
