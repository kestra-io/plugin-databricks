package io.kestra.plugin.databricks.utils;

import java.io.IOException;
import java.net.Proxy;
import java.util.Locale;
import java.util.Properties;

import com.databricks.sdk.core.DatabricksConfig;
import com.databricks.sdk.core.DatabricksException;
import com.databricks.sdk.core.ProxyConfig;
import com.databricks.sdk.core.commons.CommonsHttpClient;
import com.databricks.sdk.core.http.HttpClient;
import com.databricks.sdk.core.http.Request;
import com.databricks.sdk.core.http.Response;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.runners.RunContext;

/**
 * Applies the {@code proxy} property to the clients this plugin builds itself (Databricks SDK and
 * JDBC driver), which do not go through the Kestra HTTP client and therefore ignore {@code options.proxy}.
 *
 * <p>
 * Only HTTP proxies with optional Basic authentication are supported. Credentials are never logged
 * and never put in an exception message.
 */
public final class ProxySupport {
    public static final String DESCRIPTION = """
        HTTP proxy used for every call made to Databricks, including OAuth token requests for the OAuth M2M and Azure authentication types.
        `type` must be set to `HTTP`; `address` and `port` are required. `username` and `password` enable Basic proxy authentication and must be set together.
        SOCKS, SPNEGO, and non-proxy host lists are not supported. Google Cloud authentication and the CLI-based authentication types (`azure-cli`, `databricks-cli`) do not use this proxy.
        When set, it takes precedence over any proxy key passed in a task's JDBC `properties`.""";

    private ProxySupport() {
    }

    /**
     * Rendered, validated proxy settings.
     */
    public record Resolved(String host, int port, String username, String password) {
        public boolean authenticated() {
            return username != null;
        }

        @Override
        public String toString() {
            return "Resolved[host=" + host + ", port=" + port + ", authenticated=" + authenticated() + "]";
        }
    }

    /**
     * Renders and validates the proxy configuration.
     *
     * @return the resolved settings, or {@code null} when no proxy is configured
     */
    public static Resolved render(RunContext runContext, ProxyConfiguration proxy) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return null;
        }

        var type = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        var address = runContext.render(proxy.getAddress()).as(String.class).filter(value -> !value.isBlank()).orElse(null);
        var port = runContext.render(proxy.getPort()).as(Integer.class).orElse(null);
        var username = runContext.render(proxy.getUsername()).as(String.class).filter(value -> !value.isBlank()).orElse(null);
        var password = runContext.render(proxy.getPassword()).as(String.class).filter(value -> !value.isBlank()).orElse(null);

        if (address == null && port == null && username == null && password == null && type == Proxy.Type.DIRECT) {
            return null;
        }
        if (address == null) {
            throw new IllegalArgumentException("proxy.address is required when a proxy is configured");
        }
        if (type != Proxy.Type.HTTP) {
            throw new IllegalArgumentException("proxy.type must be HTTP when proxy.address is set, got: " + type);
        }
        if (port == null) {
            throw new IllegalArgumentException("proxy.port is required when a proxy is configured");
        }
        if ((username == null) != (password == null)) {
            throw new IllegalArgumentException("proxy.username and proxy.password must be set together");
        }

        return new Resolved(address, port, username, password);
    }

    /**
     * Builds a Databricks SDK HTTP client going through the proxy. It must be set on the config
     * before the {@code WorkspaceClient} is created so credential providers (OAuth M2M, Azure) reuse it.
     */
    public static HttpClient toSdkHttpClient(DatabricksConfig cfg, Resolved proxy) {
        var proxyConfig = new ProxyConfig()
            .setHost(proxy.host())
            .setPort(proxy.port())
            .setProxyAuthType(proxy.authenticated() ? ProxyConfig.ProxyAuthType.BASIC : ProxyConfig.ProxyAuthType.NONE);
        if (proxy.authenticated()) {
            proxyConfig.setUsername(proxy.username()).setPassword(proxy.password());
        }

        var delegate = new CommonsHttpClient.Builder()
            .withDatabricksConfig(cfg)
            .withProxyConfig(proxyConfig)
            .build();
        return new ProxyAuthCheckingClient(delegate, proxy);
    }

    /**
     * Turns a 407 from the proxy into an actionable error. A {@link DatabricksException} (unchecked, not an
     * {@code IOException}/{@code DatabricksError}) is used on purpose: the SDK retries IO failures and retriable
     * API errors, but lets other runtime exceptions propagate immediately, so a wrong password fails fast.
     */
    private record ProxyAuthCheckingClient(HttpClient delegate, Resolved proxy) implements HttpClient {
        @Override
        public Response execute(Request request) throws IOException {
            var response = delegate.execute(request);
            if (response.getStatusCode() == 407) {
                throw new DatabricksException(
                    "Proxy authentication failed (HTTP 407 Proxy Authentication Required) at " + proxy.host() + ":" + proxy.port()
                        + ": check proxy.username and proxy.password"
                );
            }
            return response;
        }
    }

    /**
     * Sets the proxy on the cfg if one is configured; no-op otherwise.
     */
    public static void applyToSdk(RunContext runContext, ProxyConfiguration proxy, DatabricksConfig cfg) throws IllegalVariableEvaluationException {
        var resolved = render(runContext, proxy);
        if (resolved != null) {
            cfg.setHttpClient(toSdkHttpClient(cfg, resolved));
        }
    }

    /**
     * Maps the proxy to Databricks JDBC driver properties, for both the main connection and CloudFetch.
     * Any proxy key already present (the driver lowercases keys, so matching is case-insensitive) is
     * removed first so the explicit proxy always wins.
     */
    public static void applyToJdbc(Properties props, Resolved proxy) {
        if (proxy == null) {
            return;
        }

        props.keySet().removeIf(key -> key instanceof String s && isProxyKey(s));

        var auth = proxy.authenticated() ? "1" : "0";
        for (var prefix : new String[]{"", "CF"}) {
            props.put("Use" + prefix + "Proxy", "1");
            props.put(prefix + "ProxyHost", proxy.host());
            props.put(prefix + "ProxyPort", String.valueOf(proxy.port()));
            props.put(prefix + "ProxyAuth", auth);
            if (proxy.authenticated()) {
                props.put(prefix + "ProxyUID", proxy.username());
                props.put(prefix + "ProxyPwd", proxy.password());
            }
        }
    }

    private static boolean isProxyKey(String key) {
        var lower = key.toLowerCase(Locale.ROOT);
        return lower.equals("useproxy") || lower.equals("usecfproxy")
            || lower.startsWith("proxy") || lower.startsWith("cfproxy");
    }
}
