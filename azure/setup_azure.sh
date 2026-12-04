#!/usr/bin/env bash
# بيجهز Azure: Resource Group + ADLS Gen2 + Containers + Service Principal + Key Vault.
# المتطلبات: az CLI (brew install azure-cli) و az login بحساب Azure for Students.
# الاستخدام: LOCATION=westeurope ./azure/setup_azure.sh
set -euo pipefail

LOCATION="${LOCATION:-westeurope}"
RG="${RG:-rg-netobs-dev}"
SUFFIX="${SUFFIX:-$RANDOM}"
SA="${SA:-netobsdl${SUFFIX}}"
KV="${KV:-kv-netobs-${SUFFIX}}"
SP_NAME="${SP_NAME:-sp-netobs-spark}"
OUT=".env.azure"

echo ">> Registering providers"
az provider register --namespace Microsoft.Storage --wait
az provider register --namespace Microsoft.KeyVault --wait

echo ">> Resource group: $RG ($LOCATION)"
az group create -n "$RG" -l "$LOCATION" -o none

echo ">> Storage account (ADLS Gen2): $SA"
az storage account create -n "$SA" -g "$RG" -l "$LOCATION" --sku Standard_LRS --kind StorageV2 \
  --hns true --min-tls-version TLS1_2 --allow-blob-public-access false -o none
SA_ID=$(az storage account show -n "$SA" -g "$RG" --query id -o tsv)

ME=$(az ad signed-in-user show --query id -o tsv)
az role assignment create --assignee-object-id "$ME" --assignee-principal-type User \
  --role "Storage Blob Data Contributor" --scope "$SA_ID" -o none
echo ">> Waiting for role propagation (45s)"; sleep 45
for c in bronze silver checkpoints; do
  az storage container create --account-name "$SA" --name "$c" --auth-mode login -o none
done

TENANT=$(az account show --query tenantId -o tsv)
{
  echo "LAKE_MODE=azure"
  echo "AZURE_STORAGE_ACCOUNT=$SA"
  echo "AZURE_TENANT_ID=$TENANT"
} > "$OUT"

echo ">> Service principal: $SP_NAME"
if SP=$(az ad sp create-for-rbac --name "$SP_NAME" --role "Storage Blob Data Contributor" \
        --scopes "$SA_ID" -o json 2>/dev/null); then
  CLIENT_ID=$(echo "$SP" | python3 -c "import sys,json;print(json.load(sys.stdin)['appId'])")
  SECRET=$(echo "$SP" | python3 -c "import sys,json;print(json.load(sys.stdin)['password'])")
  echo "AZURE_CLIENT_ID=$CLIENT_ID" >> "$OUT"

  echo ">> Key Vault: $KV"
  az keyvault create -n "$KV" -g "$RG" -l "$LOCATION" --enable-rbac-authorization true -o none
  KV_ID=$(az keyvault show -n "$KV" -g "$RG" --query id -o tsv)
  az role assignment create --assignee-object-id "$ME" --assignee-principal-type User \
    --role "Key Vault Secrets Officer" --scope "$KV_ID" -o none
  sleep 30
  az keyvault secret set --vault-name "$KV" --name spark-client-secret --value "$SECRET" -o none
  echo "KEYVAULT_NAME=$KV" >> "$OUT"
  echo "KEYVAULT_SECRET_NAME=spark-client-secret" >> "$OUT"
  echo ">> السر اتخزن في Key Vault (مش في ملف)."
else
  echo "!! مقدرتش أعمل Service Principal (غالباً صلاحيات الـ tenant في حساب الطلبة)."
  echo "!! هستخدم Storage Account Key كبديل مؤقت. وبلّغ المشرف إن الـ SP مش متاح."
  KEY=$(az storage account keys list -n "$SA" -g "$RG" --query "[0].value" -o tsv)
  echo "AZURE_STORAGE_KEY=$KEY" >> "$OUT"
fi

echo
echo "تمام. القيم اتكتبت في $OUT (متجاهل في Git). انسخها لملف .env بتاعك:"
echo "  cat $OUT >> .env   # وشيل LAKE_MODE=local القديم"
echo "ضيف Budget Alert يدوياً: Portal > Cost Management > Budgets (مثلاً 10\$)."
