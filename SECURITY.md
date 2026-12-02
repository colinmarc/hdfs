# Security policy

## Supported versions

Security fixes are applied to the latest release on the `master` branch.
Please upgrade to the newest tagged release before reporting an issue.

## Reporting a vulnerability

Please do not open a public issue for security problems.

Report vulnerabilities privately through GitHub's
[private vulnerability reporting](https://github.com/wgzhao/hdfs/security/advisories/new).
Include, where possible:

- the affected version and platform,
- a description of the issue and its impact,
- reproduction steps or a proof of concept,
- any known mitigations.

You can expect an acknowledgement as soon as possible, usually within a few
days. Once a fix is available, we will coordinate disclosure with you and
credit you in the advisory unless you prefer to remain anonymous.

## Scope

Areas of particular interest include:

- authentication and authorization (Kerberos, delegation tokens, block tokens),
- SASL integrity/privacy and AES-CTR data-transfer encryption,
- credential and token handling (ccaches, token files, KMS interaction),
- memory safety and denial-of-service issues in the RPC and data-transfer
  parsers.

This project is a client library; vulnerabilities in Hadoop itself should be
reported to the Apache Hadoop project.
