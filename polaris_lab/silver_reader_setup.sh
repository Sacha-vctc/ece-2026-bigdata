#!/usr/bin/env bash
# Lab 09, exercise 2: a catalog role restricted to the `silver` namespace.
#
#   principal silver_reader -> principal role silver_data_reader -> catalog role silver_reader
#   silver_reader: TABLE_LIST, TABLE_READ_PROPERTIES, TABLE_READ_DATA, NAMESPACE_READ_PROPERTIES
#                  on the namespace `silver` only (no catalog-level privilege)
#
# The credentials of the new principal are appended to ~/.polaris-credentials.env, outside the repository.
set -euo pipefail

: "${POLARIS_URI:?}" "${POLARIS_CATALOG:?}"
API="$POLARIS_URI/api/management/v1"
# The root secret is read from the Kubernetes secret created in the deployment lab, never typed
ROOT_SECRET="$(kubectl get secret polaris-credential -o jsonpath='{.data.POLARIS_ROOT_SECRET}' | base64 -d)"
TOKEN="$(curl -fsS "$POLARIS_URI/api/catalog/v1/oauth/tokens" \
  -d grant_type=client_credentials -d client_id=root -d client_secret="$ROOT_SECRET" \
  -d scope=PRINCIPAL_ROLE:ALL | jq -r .access_token)"

call() {  # call METHOD PATH [JSON]
  curl -sS -o /tmp/polaris_response.json -w '%{http_code}' -X "$1" "$API$2" \
    -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" ${3:+-d "$3"}
}

echo "Catalog role silver_reader: HTTP $(call POST "/catalogs/$POLARIS_CATALOG/catalog-roles" \
  '{"catalogRole":{"name":"silver_reader","properties":{}}}')"

for privilege in TABLE_LIST TABLE_READ_PROPERTIES TABLE_READ_DATA NAMESPACE_READ_PROPERTIES; do
  echo "Grant $privilege on namespace silver: HTTP $(call PUT \
    "/catalogs/$POLARIS_CATALOG/catalog-roles/silver_reader/grants" \
    "{\"grant\":{\"type\":\"namespace\",\"namespace\":[\"silver\"],\"privilege\":\"$privilege\"}}")"
done

echo "Principal role silver_data_reader: HTTP $(call POST /principal-roles \
  '{"principalRole":{"name":"silver_data_reader","properties":{}}}')"
echo "Catalog role -> principal role: HTTP $(call PUT \
  "/principal-roles/silver_data_reader/catalog-roles/$POLARIS_CATALOG" \
  '{"catalogRole":{"name":"silver_reader"}}')"

status="$(call POST /principals \
  '{"principal":{"name":"silver_reader","properties":{}},"credentialRotationRequired":false}')"
echo "Principal silver_reader: HTTP $status"
if [ "$status" = "201" ] || [ "$status" = "200" ]; then
  jq -r '"POLARIS_SILVER_READER_CREDENTIAL=\"\(.credentials.clientId):\(.credentials.clientSecret)\""' \
    /tmp/polaris_response.json >> /home/onyxia/.polaris-credentials.env
  echo "Credentials appended to ~/.polaris-credentials.env"
fi
rm -f /tmp/polaris_response.json
echo "Principal role -> principal: HTTP $(call PUT /principals/silver_reader/principal-roles \
  '{"principalRole":{"name":"silver_data_reader"}}')"

echo "--- Grants of silver_reader"
call GET "/catalogs/$POLARIS_CATALOG/catalog-roles/silver_reader/grants" >/dev/null
jq -c '.grants[]' /tmp/polaris_response.json
rm -f /tmp/polaris_response.json
