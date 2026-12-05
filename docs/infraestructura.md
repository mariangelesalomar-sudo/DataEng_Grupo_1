# Infraestructura en Azure

Todo en un único Resource Group. Los nombres son ejemplos: ajustarlos a los del grupo.

## 1. Recursos (Azure Portal o CLI)

```bash
RG=rg-dataeng-grupo1
LOC=eastus2
SA=stdataenggrupo1          # minúsculas, sin guiones, único en Azure

az group create -n $RG -l $LOC

# Storage Account ADLS Gen2 (hierarchical namespace)
az storage account create -n $SA -g $RG -l $LOC --sku Standard_LRS --kind StorageV2 --hns true
az storage container create --account-name $SA -n lakehouse --auth-mode login

# Access Connector: identidad administrada que usa Unity Catalog para leer/escribir el storage
az databricks access-connector create -n ac-dataeng-grupo1 -g $RG -l $LOC --identity-type SystemAssigned
```

Darle al Access Connector el rol **Storage Blob Data Contributor** sobre la Storage Account
(*Storage Account → Access control (IAM) → Add role assignment → Managed identity*).

El workspace de Azure Databricks ya existe: `adb-7405617241805135.15.azuredatabricks.net`.

## 2. Unity Catalog (Catalog Explorer → External data, o SQL)

```sql
-- Storage Credential con el Access Connector (requiere permisos de metastore admin o CREATE STORAGE CREDENTIAL)
-- Se crea desde Catalog Explorer → External data → Credentials → Create credential (Azure Managed Identity),
-- pegando el Resource ID del Access Connector.

CREATE EXTERNAL LOCATION IF NOT EXISTS el_grupo1_lakehouse
  URL 'abfss://lakehouse@stdataenggrupo1.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL sc_grupo1)
  COMMENT 'Lakehouse del TPI Vuelos - Grupo 1';
```

El catálogo, los esquemas y el volumen los crea la tarea `setup` del Job. Pasar la ubicación con
`--var catalog_managed_location=abfss://lakehouse@stdataenggrupo1.dfs.core.windows.net/grupo1_vuelos_dev`.

## 3. Permisos para la cátedra

La tarea `setup` otorga `USE CATALOG` y `USE SCHEMA, SELECT` sobre `gold` al principal indicado en
`--var gold_reader=...`. En GitHub: dar acceso de lectura al repo (si fuera privado).
