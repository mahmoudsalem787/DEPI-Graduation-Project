from spark import config as C


def test_azure_storage_key_is_kept_out_of_spark_builder_config(monkeypatch):
    monkeypatch.setattr(C, "ACCOUNT", "teststorage")
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_KEY", "test-only-secret")

    safe, secret = C.azure_hadoop_conf()

    assert safe == {}
    assert secret == {
        "fs.azure.account.key.teststorage.dfs.core.windows.net": "test-only-secret"
    }
    assert all("test-only-secret" not in value for value in safe.values())


def test_service_principal_secret_is_kept_out_of_spark_builder_config(monkeypatch):
    monkeypatch.setattr(C, "ACCOUNT", "teststorage")
    monkeypatch.setenv("AZURE_TENANT_ID", "test-tenant")
    monkeypatch.setenv("AZURE_CLIENT_ID", "test-client")
    monkeypatch.setenv("AZURE_CLIENT_SECRET", "test-only-secret")
    monkeypatch.delenv("AZURE_STORAGE_ACCOUNT_KEY", raising=False)

    safe, secret = C.azure_hadoop_conf()

    assert safe["spark.hadoop.fs.azure.account.oauth2.client.id.teststorage.dfs.core.windows.net"] \
        == "test-client"
    assert secret == {
        "fs.azure.account.oauth2.client.secret.teststorage.dfs.core.windows.net": "test-only-secret"
    }
    assert all("test-only-secret" not in value for value in safe.values())
