"""Collect Konflux signing configuration parameters.

Retrieve keyless signing parameters from the cluster-config ConfigMap and
extract the attestation verification public key from the EnterpriseContractPolicy
JSON, then write them to Tekton result files. If the ConfigMap is not found,
output empty strings for ConfigMap parameters except enableKeylessSigning which
defaults to "false".
"""

from .collect_signing_params import (  # noqa: F401
    RESULT_KEYS,
    USAGE,
    collect_signing_params,
    extract_public_key_from_policy,
    extract_signing_params_from_configmap,
    get_empty_signing_params,
    main,
    parse_args,
    write_result_files,
)
