package io.kestra.plugin.databricks.lakebase;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.databricks.AuthProxyServer;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;

@KestraTest
class LakebaseProxyTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void oauthTokenAndApiCallsGoThroughAuthenticatedProxy() throws Exception {
        try (var proxy = new AuthProxyServer(uri ->
        {
            var path = uri.getPath();
            if (path.contains("well-known")) {
                return "{\"authorization_endpoint\":\"http://databricks.test/oidc/v1/authorize\",\"token_endpoint\":\"http://databricks.test/oidc/v1/token\"}";
            }
            if (path.contains("oidc/v1/token")) {
                return "{\"access_token\":\"oauth-token\",\"token_type\":\"Bearer\",\"expires_in\":3600}";
            }
            if (path.contains("credential")) {
                return "{\"token\":\"db-credential\"}";
            }
            return "{\"status\":{\"hosts\":{\"host\":\"lakebase.internal\"}}}";
        })) {
            var task = Query.builder()
                .id(IdUtils.create())
                .type(Query.class.getName())
                .workspaceHost(Property.ofValue("http://databricks.test"))
                .clientId(Property.ofValue("client"))
                .clientSecret(Property.ofValue("secret"))
                .endpoint(Property.ofValue("projects/p/branches/b/endpoints/e"))
                .database(Property.ofValue("db"))
                .proxy(
                    ProxyConfiguration.builder()
                        .type(Property.ofValue(Proxy.Type.HTTP))
                        .address(Property.ofValue("127.0.0.1"))
                        .port(Property.ofValue(proxy.port()))
                        .username(Property.ofValue(AuthProxyServer.USERNAME))
                        .password(Property.ofValue(AuthProxyServer.PASSWORD))
                        .build()
                )
                .build();

            var client = LakebaseService.defaultClient(runContextFactory.of(), task);

            assertThat(client.generateDatabaseCredential("projects/p/branches/b/endpoints/e"), is("db-credential"));
            assertThat(client.resolveHost("projects/p/branches/b/endpoints/e"), is("lakebase.internal"));
            assertThat(proxy.authenticated().stream().map(AuthProxyServer.Seen::uri).toList(), hasItem("http://databricks.test/oidc/v1/token"));
        }
    }
}
