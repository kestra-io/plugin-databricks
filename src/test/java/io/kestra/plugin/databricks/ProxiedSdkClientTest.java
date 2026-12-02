package io.kestra.plugin.databricks;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import com.databricks.sdk.service.iam.MeRequest;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.databricks.cluster.CreateCluster;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ProxiedSdkClientTest {
    @Inject
    private RunContextFactory runContextFactory;

    private CreateCluster task(int port, String password) {
        return CreateCluster.builder()
            .id(IdUtils.create())
            .type(CreateCluster.class.getName())
            // not resolvable: only reachable through the proxy
            .host(Property.ofValue("http://databricks.test"))
            .authentication(AbstractTask.AuthenticationConfig.builder().token(Property.ofValue("dapi-token")).build())
            .proxy(
                ProxyConfiguration.builder()
                    .type(Property.ofValue(Proxy.Type.HTTP))
                    .address(Property.ofValue("127.0.0.1"))
                    .port(Property.ofValue(port))
                    .username(Property.ofValue(AuthProxyServer.USERNAME))
                    .password(Property.ofValue(password))
                    .build()
            )
            .build();
    }

    @Test
    void sdkCallsGoThroughAuthenticatedProxy() throws Exception {
        try (var proxy = new AuthProxyServer(uri -> "{\"userName\":\"kestra\"}")) {
            var task = task(proxy.port(), AuthProxyServer.PASSWORD);
            var client = task.workspaceClient(runContextFactory.of());

            assertThat(client.currentUser().me(new MeRequest()).getUserName(), is("kestra"));
            assertThat(proxy.authenticated(), is(not(empty())));
        }
    }

    @Test
    void wrongProxyPasswordFailsWithoutLeakingIt() throws Exception {
        try (var proxy = new AuthProxyServer(uri -> "{}")) {
            var task = task(proxy.port(), "wrong-password-123");
            var client = task.workspaceClient(runContextFactory.of());

            var e = assertThrows(Exception.class, () -> client.currentUser().me(new MeRequest()));
            assertThat(e.getMessage(), containsString("Proxy authentication failed (HTTP 407"));
            assertThat(e.getMessage(), containsString("127.0.0.1:" + proxy.port()));
            assertThat(e.getMessage(), containsString("check proxy.username and proxy.password"));
            assertThat(e.getMessage(), not(containsString("wrong-password-123")));
            assertThat(proxy.authenticated().size(), is(0));
        }
    }
}
