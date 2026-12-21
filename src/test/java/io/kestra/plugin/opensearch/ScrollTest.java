package io.kestra.plugin.opensearch;

import java.io.BufferedInputStream;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.plugin.opensearch.shared.OpensearchConnection;

import io.micronaut.context.annotation.Value;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@KestraTest
class ScrollTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Value("${openSearch-hosts}")
    private List<String> hosts;

    @Inject
    private StorageInterface storageInterface;

    @BeforeEach
    void initData() throws Exception {
        TestUtils.initData(runContextFactory, storageInterface, hosts);
    }

    @Test
    void run() throws Exception {
        RunContext runContext = runContextFactory.of();

        Scroll task = Scroll.builder()
            .connection(OpensearchConnection.builder().hosts(Property.ofValue(hosts)).build())
            .indexes(Property.ofValue(Collections.singletonList("gbif")))
            .request("""
                {
                    "query": {
                        "term": {
                            "key": "925277090"
                        }
                    }
                }""")
            .build();

        Scroll.Output run = task.run(runContext);

        assertThat(run.getSize(), is(1L));
    }

    @Test
    void runFull() throws Exception {
        RunContext runContext = runContextFactory.of();

        Scroll task = Scroll.builder()
            .connection(OpensearchConnection.builder().hosts(Property.ofValue(hosts)).build())
            .indexes(Property.ofValue(Collections.singletonList("gbif")))
            .request("""
                {
                    "query": {
                        "match_all": {}
                    }
                }""")
            .build();

        Scroll.Output run = task.run(runContext);

        assertThat(run.getSize(), is(900L));
    }

    @Test
    void runMultiplePages() throws Exception {
        var runContext = runContextFactory.of();

        var task = Scroll.builder()
            .id(UUID.randomUUID().toString())
            .connection(OpensearchConnection.builder().hosts(Property.ofValue(hosts)).build())
            .indexes(Property.ofValue(Collections.singletonList("gbif")))
            .request("""
                {
                    "size": 100,
                    "query": {
                        "match_all": {}
                    }
                }""")
            .build();

        var run = task.run(runContext);

        assertThat(run.getSize(), is(900L));

        var keys = new HashSet<Object>();
        try (var input = new BufferedInputStream(storageInterface.get(TenantService.MAIN_TENANT, null, run.getUri()))) {
            FileSerde.read(input, row -> keys.add(((Map<?, ?>) row).get("key")));
        }

        assertThat(keys.size(), is(900));
    }
}
