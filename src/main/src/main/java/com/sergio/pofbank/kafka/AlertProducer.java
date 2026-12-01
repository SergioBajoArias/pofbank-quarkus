package com.sergio.pofbank.kafka;

import com.sergio.pofbank.model.Alert;
import com.sergio.pofbank.model.Quote;
import com.sergio.pofbank.model.Rule;
import io.quarkus.kafka.client.serialization.ObjectMapperSerde;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ValueAndTimestamp;

import java.time.Instant;

@ApplicationScoped
@Slf4j
public class AlertProducer {

    @Produces
    public Topology buildTopology() {
        log.info("Creating topology...");

        StreamsBuilder builder = new StreamsBuilder();

        ObjectMapperSerde<Quote> quoteSerde = new ObjectMapperSerde<>(Quote.class);
        ObjectMapperSerde<Rule> ruleSerde = new ObjectMapperSerde<>(Rule.class);
        ObjectMapperSerde<Alert> alertSerde = new ObjectMapperSerde<>(Alert.class);

        GlobalKTable<String, Rule> rules = builder.globalTable("rule-topic", Consumed.with(Serdes.String(), ruleSerde));

        builder
                .stream("quote-topic", Consumed.with(Serdes.String(), quoteSerde))
                .process(() -> new Processor<String, Quote, String, Alert>() {
                    private ProcessorContext<String, Alert> ctx;
                    private KeyValueStore<String, ValueAndTimestamp<Rule>> ruleStore;

                    @Override
                    public void init(ProcessorContext<String, Alert> context) {
                        Processor.super.init(context);
                        this.ctx = context;
                        this.ruleStore = context.getStateStore(rules.queryableStoreName());
                    }

                    @Override
                    public void process(Record<String, Quote> record) {
                        Quote quote = record.value();
                        try (KeyValueIterator<String, ValueAndTimestamp<Rule>> it = ruleStore.all()) {
                            while (it.hasNext()) {
                                Rule rule = it.next().value.value();
                                if (rule.getIsin().equals(quote.getIsin()) && rule.getCountry() == quote.getCountry() && rule.getLowValue() <= quote.getPrice() && rule.getHighValue() >= quote.getPrice()) {
                                    ctx.forward(record.withKey(quote.getIsin())
                                            .withValue(Alert.builder()
                                                    .isin(quote.getIsin())
                                                    .country(quote.getCountry())
                                                    .price(quote.getPrice())
                                                    .datetime(Instant.now())
                                                    .build()));
                                }
                            }
                        }
                    }

                    @Override
                    public void close() {
                        Processor.super.close();
                    }
                })
                .to("alert-topic", Produced.with(Serdes.String(), alertSerde));

        log.info("Topology created");

        return builder.build();
    }
}
