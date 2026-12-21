package io.kestra.plugin.opensearch;

import java.io.*;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.Time;
import org.opensearch.client.opensearch.core.ClearScrollRequest;
import org.opensearch.client.opensearch.core.ScrollRequest;
import org.opensearch.client.opensearch.core.SearchRequest;
import org.opensearch.client.opensearch.core.SearchResponse;
import org.opensearch.client.opensearch.core.search.HitsMetadata;
import org.opensearch.client.transport.rest_client.RestClientTransport;
import org.slf4j.Logger;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Scroll and store OpenSearch results",
    description = "Executes a scroll search with 60s keep-alive and streams all hits to an Internal Storage file; clears the scroll id when finished."
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: opensearch_scroll
                namespace: company.team

                tasks:
                  - id: scroll
                    type: io.kestra.plugin.opensearch.Scroll
                    connection:
                      hosts:
                        - "http://localhost:9200"
                    indexes:
                      - "my_index"
                    request:
                      query:
                        term:
                          name:
                            value: 'john'
                """
        )
    }
)
public class Scroll extends AbstractSearch implements RunnableTask<Scroll.Output> {
    @Override
    public Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();
        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();

        try (
            RestClientTransport transport = this.connection.client(runContext);
            OutputStream output = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)
        ) {
            OpenSearchClient client = new OpenSearchClient(transport);
            // build request
            SearchRequest.Builder request = this.request(runContext, transport);

            request.scroll(new Time.Builder().time("60s").build());

            logger.debug("Starting query: {}", request);

            // start scroll
            AtomicLong recordsCount = new AtomicLong();
            AtomicLong requestsCount = new AtomicLong();
            AtomicLong requestsDuration = new AtomicLong();

            var scrollId = new AtomicReference<String>();

            try {
                SearchResponse<Map> searchResponse = client.search(request.build(), Map.class);
                scrollId.set(searchResponse.scrollId());
                requestsDuration.addAndGet(searchResponse.took());
                requestsCount.incrementAndGet();

                // FileSerde.writeAll closes the output stream, so all pages must go through a single call
                var hitFlux = Flux.just(searchResponse.hits())
                    .expand(hits ->
                    {
                        if (hits.hits().isEmpty()) {
                            return Mono.empty();
                        }

                        return Mono.fromCallable(() ->
                        {
                            var scrollResponse = client.scroll(
                                new ScrollRequest.Builder()
                                    .scrollId(scrollId.get())
                                    .scroll(new Time.Builder().time("60s").build())
                                    .build(),
                                Map.class
                            );
                            scrollId.set(scrollResponse.scrollId());
                            if (!scrollResponse.hits().hits().isEmpty()) {
                                requestsDuration.addAndGet(scrollResponse.took());
                                requestsCount.incrementAndGet();
                            }
                            return scrollResponse.hits();
                        });
                    }, 1)
                    .concatMapIterable(HitsMetadata::hits, 1)
                    .map(hit -> hit.source());

                recordsCount.set(FileSerde.writeAll(output, hitFlux).blockOptional().orElse(0L));
            } catch (IOException e) {
                throw new RuntimeException(e);
            } finally {
                this.clearScrollId(logger, client, scrollId.get());
            }

            // metrics
            runContext.metric(Counter.of("requests.count", requestsCount.get()));
            runContext.metric(Counter.of("records", recordsCount.get()));
            runContext.metric(Timer.of("requests.duration", Duration.ofNanos(requestsDuration.get())));

            // outputs
            return Output.builder()
                .size(recordsCount.get())
                .uri(runContext.storage().putFile(tempFile))
                .build();
        }
    }

    private void clearScrollId(Logger logger, OpenSearchClient client, String scrollId) {
        if (scrollId == null) {
            return;
        }

        ClearScrollRequest clearScrollRequest = new ClearScrollRequest.Builder()
            .scrollId(scrollId)
            .build();

        try {
            client.clearScroll(clearScrollRequest);
        } catch (IOException | RuntimeException e) {
            logger.warn("Failed to clear scroll", e);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Number of rows fetched"
        )
        private Long size;

        @Schema(
            title = "URI of stored result"
        )
        private URI uri;
    }
}
