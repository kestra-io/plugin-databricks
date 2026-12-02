package io.kestra.plugin.databricks.utils;

import java.net.Proxy;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ProxySupportTest {
    @Inject
    private RunContextFactory runContextFactory;

    private ProxyConfiguration.ProxyConfigurationBuilder http() {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("proxy.example.com"))
            .port(Property.ofValue(3128));
    }

    @Test
    void nullProxyIsNoop() throws Exception {
        assertThat(ProxySupport.render(runContextFactory.of(), null), is(nullValue()));
    }

    @Test
    void rejectsDirectTypeWithAddress() {
        var proxy = ProxyConfiguration.builder().address(Property.ofValue("p")).port(Property.ofValue(1)).build();
        var e = assertThrows(IllegalArgumentException.class, () -> ProxySupport.render(runContextFactory.of(), proxy));
        assertThat(e.getMessage(), containsString("proxy.type must be HTTP"));
    }

    @Test
    void rejectsSocks() {
        var proxy = http().type(Property.ofValue(Proxy.Type.SOCKS)).build();
        var e = assertThrows(IllegalArgumentException.class, () -> ProxySupport.render(runContextFactory.of(), proxy));
        assertThat(e.getMessage(), containsString("SOCKS"));
    }

    @Test
    void requiresAddressAndPort() {
        var noAddress = ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).port(Property.ofValue(1)).build();
        assertThrows(IllegalArgumentException.class, () -> ProxySupport.render(runContextFactory.of(), noAddress));
        var noPort = ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).address(Property.ofValue("p")).build();
        assertThrows(IllegalArgumentException.class, () -> ProxySupport.render(runContextFactory.of(), noPort));
    }

    @Test
    void usernameAndPasswordMustBeSetTogether() {
        var onlyUser = http().username(Property.ofValue("u")).build();
        assertThrows(IllegalArgumentException.class, () -> ProxySupport.render(runContextFactory.of(), onlyUser));
        var onlyPassword = http().password(Property.ofValue("secret-pw")).build();
        var e = assertThrows(IllegalArgumentException.class, () -> ProxySupport.render(runContextFactory.of(), onlyPassword));
        assertThat(e.getMessage(), not(containsString("secret-pw")));
    }

    @Test
    void resolvedToStringHidesPassword() throws Exception {
        var resolved = ProxySupport.render(runContextFactory.of(), http().username(Property.ofValue("u")).password(Property.ofValue("secret-pw")).build());
        assertThat(resolved.toString(), not(containsString("secret-pw")));
    }

    @Test
    void jdbcMappingWithCredentials() throws Exception {
        var resolved = ProxySupport.render(runContextFactory.of(), http().username(Property.ofValue("u")).password(Property.ofValue("p")).build());
        var props = new Properties();
        ProxySupport.applyToJdbc(props, resolved);

        assertThat(props.get("UseProxy"), is("1"));
        assertThat(props.get("ProxyHost"), is("proxy.example.com"));
        assertThat(props.get("ProxyPort"), is("3128"));
        assertThat(props.get("ProxyAuth"), is("1"));
        assertThat(props.get("ProxyUID"), is("u"));
        assertThat(props.get("ProxyPwd"), is("p"));
        assertThat(props.get("UseCFProxy"), is("1"));
        assertThat(props.get("CFProxyHost"), is("proxy.example.com"));
        assertThat(props.get("CFProxyPort"), is("3128"));
        assertThat(props.get("CFProxyAuth"), is("1"));
        assertThat(props.get("CFProxyUID"), is("u"));
        assertThat(props.get("CFProxyPwd"), is("p"));
    }

    @Test
    void jdbcMappingWithoutCredentials() throws Exception {
        var props = new Properties();
        ProxySupport.applyToJdbc(props, ProxySupport.render(runContextFactory.of(), http().build()));

        assertThat(props.get("ProxyAuth"), is("0"));
        assertThat(props.get("CFProxyAuth"), is("0"));
        assertThat(props.containsKey("ProxyUID"), is(false));
        assertThat(props.containsKey("CFProxyPwd"), is(false));
    }

    @Test
    void explicitProxyReplacesUserProxyKeysCaseInsensitively() throws Exception {
        var props = new Properties();
        props.putAll(Map.of("PROXYHOST", "evil", "useproxy", "0", "ProxyUid", "x", "cfproxypwd", "x", "UseSystemProxy", "1", "HttpPath", "/sql"));
        ProxySupport.applyToJdbc(props, ProxySupport.render(runContextFactory.of(), http().build()));

        assertThat(props.containsKey("PROXYHOST"), is(false));
        assertThat(props.containsKey("useproxy"), is(false));
        assertThat(props.containsKey("ProxyUid"), is(false));
        assertThat(props.containsKey("cfproxypwd"), is(false));
        assertThat(props.containsKey("UseSystemProxy"), is(false));
        assertThat(props.get("ProxyHost"), is("proxy.example.com"));
        assertThat(props.get("HttpPath"), is("/sql"));
    }
}
