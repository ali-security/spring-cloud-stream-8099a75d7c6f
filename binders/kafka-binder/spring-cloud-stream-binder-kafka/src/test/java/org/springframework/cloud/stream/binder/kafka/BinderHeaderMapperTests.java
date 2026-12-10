/*
 * Copyright 2026-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.cloud.stream.binder.kafka;

import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import org.springframework.messaging.MessageHeaders;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link BinderHeaderMapper} default trusted packages.
 *
 * @see <a href="https://github.com/advisories/GHSA-j34j-5m9r-p984">GHSA-j34j-5m9r-p984</a>
 */
class BinderHeaderMapperTests {

	@Test
	void javaNetTypesAreNotTrustedByDefault() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		assertThat(mapper.getTrustedPackages()).doesNotContain("java.net");
		assertThat(mapper.trusted("java.net.URL")).isFalse();
		assertThat(mapper.trusted("java.net.URI")).isFalse();
		assertThat(mapper.trusted("java.net.InetAddress")).isFalse();
		assertThat(mapper.trusted("java.net.InetSocketAddress")).isFalse();
		assertThat(mapper.trusted("java.net.http.HttpClient")).isFalse();
	}

	@Test
	void defaultTrustedPackagesStillTrusted() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		assertThat(mapper.trusted("java.lang.String")).isTrue();
		assertThat(mapper.trusted("java.util.UUID")).isTrue();
		assertThat(mapper.trusted("org.springframework.util.MimeType")).isTrue();
		assertThat(mapper.trusted(BinderHeaderMapper.NonTrustedHeaderType.class.getName())).isTrue();
	}

	@Test
	void inboundInetAddressHeaderIsNotDeserialized() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		Headers source = new RecordHeaders();
		source.add(new RecordHeader("addr", "\"127.0.0.1\"".getBytes(StandardCharsets.UTF_8)));
		source.add(new RecordHeader(BinderHeaderMapper.JSON_TYPES,
				"{\"addr\":\"java.net.InetAddress\"}".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(source, headers);
		assertThat(headers.get("addr")).isInstanceOf(BinderHeaderMapper.NonTrustedHeaderType.class);
		BinderHeaderMapper.NonTrustedHeaderType nonTrusted = (BinderHeaderMapper.NonTrustedHeaderType) headers.get("addr");
		assertThat(nonTrusted.getUntrustedType()).isEqualTo("java.net.InetAddress");
		assertThat(new String(nonTrusted.getHeaderValue(), StandardCharsets.UTF_8)).isEqualTo("\"127.0.0.1\"");
	}

	@Test
	void inboundUrlHeaderIsNotDeserialized() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		Headers source = new RecordHeaders();
		source.add(new RecordHeader("url", "\"http://attacker.example/\"".getBytes(StandardCharsets.UTF_8)));
		source.add(new RecordHeader(BinderHeaderMapper.JSON_TYPES,
				"{\"url\":\"java.net.URL\"}".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(source, headers);
		assertThat(headers.get("url")).isInstanceOf(BinderHeaderMapper.NonTrustedHeaderType.class);
		assertThat(((BinderHeaderMapper.NonTrustedHeaderType) headers.get("url")).getUntrustedType())
				.isEqualTo("java.net.URL");
	}

	@Test
	void propagatedNonTrustedJavaNetHeaderIsNotDeserialized() throws Exception {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		BinderHeaderMapper.NonTrustedHeaderType upstream = new BinderHeaderMapper.NonTrustedHeaderType(
				"\"http://attacker.example/\"".getBytes(StandardCharsets.UTF_8), "java.net.URL");
		Headers source = new RecordHeaders();
		source.add(new RecordHeader("url", mapper.getObjectMapper().writeValueAsBytes(upstream)));
		source.add(new RecordHeader(BinderHeaderMapper.JSON_TYPES,
				("{\"url\":\"" + BinderHeaderMapper.NonTrustedHeaderType.class.getName() + "\"}")
						.getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(source, headers);
		assertThat(headers.get("url")).isInstanceOf(BinderHeaderMapper.NonTrustedHeaderType.class);
		assertThat(((BinderHeaderMapper.NonTrustedHeaderType) headers.get("url")).getUntrustedType())
				.isEqualTo("java.net.URL");
	}

	@Test
	void javaNetHeaderRoundTripIsNotTrusted() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		URI uri = URI.create("http://attacker.example/path");
		Headers target = new RecordHeaders();
		mapper.fromHeaders(new MessageHeaders(Collections.<String, Object>singletonMap("uri", uri)), target);
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(target, headers);
		assertThat(headers.get("uri")).isInstanceOf(BinderHeaderMapper.NonTrustedHeaderType.class);
		assertThat(((BinderHeaderMapper.NonTrustedHeaderType) headers.get("uri")).getUntrustedType())
				.isEqualTo(URI.class.getName());
	}

	@Test
	void javaNetTypesTrustedWhenExplicitlyAdded() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		mapper.addTrustedPackages("java.net");
		assertThat(mapper.trusted("java.net.InetAddress")).isTrue();
		Headers source = new RecordHeaders();
		source.add(new RecordHeader("addr", "\"127.0.0.1\"".getBytes(StandardCharsets.UTF_8)));
		source.add(new RecordHeader(BinderHeaderMapper.JSON_TYPES,
				"{\"addr\":\"java.net.InetAddress\"}".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(source, headers);
		assertThat(headers.get("addr")).isInstanceOf(InetAddress.class);
	}

	@Test
	void subPackagesOfDefaultTrustedPackagesAreNotTrusted() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		assertThat(mapper.trusted("java.util.concurrent.ConcurrentHashMap")).isFalse();
		assertThat(mapper.trusted("java.util.concurrent.atomic.AtomicInteger")).isFalse();
		assertThat(mapper.trusted("java.lang.reflect.Method")).isFalse();
		assertThat(mapper.trusted("java.lang.invoke.MethodHandle")).isFalse();
		assertThat(mapper.trusted("org.springframework.util.xml.StaxUtils")).isFalse();
		assertThat(mapper.trusted("java.util.UUID")).isTrue();
		assertThat(mapper.trusted("java.lang.String")).isTrue();
		assertThat(mapper.trusted("org.springframework.util.MimeType")).isTrue();
	}

	@Test
	void subPackagesOfAddedTrustedPackagesAreNotTrusted() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		mapper.addTrustedPackages("com.example");
		assertThat(mapper.trusted("com.example.Foo")).isTrue();
		assertThat(mapper.trusted("com.example.sub.Foo")).isFalse();
		assertThat(mapper.trusted("com.examplefoo.Foo")).isFalse();
		assertThat(mapper.trusted("com.Foo")).isFalse();
		assertThat(mapper.trusted("Foo")).isFalse();
	}

	@Test
	void allPackagesTrustedWithWildcard() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		mapper.addTrustedPackages("*");
		assertThat(mapper.getTrustedPackages()).isEmpty();
		assertThat(mapper.trusted("com.example.sub.Foo")).isTrue();
		assertThat(mapper.trusted("java.util.concurrent.atomic.AtomicInteger")).isTrue();
	}

	@Test
	void inboundSubPackageHeaderIsNotDeserialized() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		Headers source = new RecordHeaders();
		source.add(new RecordHeader("counter", "5".getBytes(StandardCharsets.UTF_8)));
		source.add(new RecordHeader(BinderHeaderMapper.JSON_TYPES,
				"{\"counter\":\"java.util.concurrent.atomic.AtomicInteger\"}".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(source, headers);
		assertThat(headers.get("counter")).isInstanceOf(BinderHeaderMapper.NonTrustedHeaderType.class);
		BinderHeaderMapper.NonTrustedHeaderType nonTrusted =
				(BinderHeaderMapper.NonTrustedHeaderType) headers.get("counter");
		assertThat(nonTrusted.getUntrustedType()).isEqualTo("java.util.concurrent.atomic.AtomicInteger");
		assertThat(new String(nonTrusted.getHeaderValue(), StandardCharsets.UTF_8)).isEqualTo("5");
	}

	@Test
	void propagatedNonTrustedSubPackageHeaderIsNotDeserialized() throws Exception {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		BinderHeaderMapper.NonTrustedHeaderType upstream = new BinderHeaderMapper.NonTrustedHeaderType(
				"5".getBytes(StandardCharsets.UTF_8), "java.util.concurrent.atomic.AtomicInteger");
		Headers source = new RecordHeaders();
		source.add(new RecordHeader("counter", mapper.getObjectMapper().writeValueAsBytes(upstream)));
		source.add(new RecordHeader(BinderHeaderMapper.JSON_TYPES,
				("{\"counter\":\"" + BinderHeaderMapper.NonTrustedHeaderType.class.getName() + "\"}")
						.getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(source, headers);
		assertThat(headers.get("counter")).isInstanceOf(BinderHeaderMapper.NonTrustedHeaderType.class);
		assertThat(((BinderHeaderMapper.NonTrustedHeaderType) headers.get("counter")).getUntrustedType())
				.isEqualTo("java.util.concurrent.atomic.AtomicInteger");
	}

	@Test
	void inboundSubPackageHeaderOfAddedTrustedPackageIsNotDeserialized() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		mapper.addTrustedPackages("java.util.concurrent");
		Headers source = new RecordHeaders();
		source.add(new RecordHeader("counter", "5".getBytes(StandardCharsets.UTF_8)));
		source.add(new RecordHeader(BinderHeaderMapper.JSON_TYPES,
				"{\"counter\":\"java.util.concurrent.atomic.AtomicInteger\"}".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(source, headers);
		assertThat(headers.get("counter")).isInstanceOf(BinderHeaderMapper.NonTrustedHeaderType.class);
	}

	@Test
	void exactTrustedPackageHeaderIsDeserialized() {
		BinderHeaderMapper mapper = new BinderHeaderMapper();
		mapper.addTrustedPackages("java.util.concurrent.atomic");
		Headers source = new RecordHeaders();
		source.add(new RecordHeader("counter", "5".getBytes(StandardCharsets.UTF_8)));
		source.add(new RecordHeader(BinderHeaderMapper.JSON_TYPES,
				"{\"counter\":\"java.util.concurrent.atomic.AtomicInteger\"}".getBytes(StandardCharsets.UTF_8)));
		Map<String, Object> headers = new HashMap<>();
		mapper.toHeaders(source, headers);
		assertThat(headers.get("counter")).isInstanceOf(AtomicInteger.class);
		assertThat(((AtomicInteger) headers.get("counter")).get()).isEqualTo(5);
	}

}
