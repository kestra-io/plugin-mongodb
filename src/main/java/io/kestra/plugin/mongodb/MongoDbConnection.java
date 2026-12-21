package io.kestra.plugin.mongodb;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@NoArgsConstructor
@Getter
public class MongoDbConnection {
    @Schema(
        title = "Connection string to MongoDB server",
        description = """
            [URL format](https://docs.mongodb.com/manual/reference/connection-string/) like `mongodb://mongodb0.example.com:27017`.
            Each task run and each trigger poll opens its own client and closes it when done. The client keeps up to two monitoring connections to each server, plus one connection for each operation in progress, so a task on a standalone server uses up to three connections. When MongoDB has reached its connection limit (`net.maxIncomingConnections`), it closes new connections without replying, and the task fails with a message that says so."""
    )
    @NotNull
    @PluginProperty(secret = true)
    private Property<@NotEmpty String> uri;

    MongoClientSettings clientSettings(RunContext runContext) throws IllegalVariableEvaluationException {
        return MongoClientSettings.builder()
            .applyConnectionString(new ConnectionString(runContext.render(uri).as(String.class).orElseThrow()))
            .build();
    }

    /**
     * Creates the task's client from {@link #clientSettings(RunContext)} with {@code listener} attached, so the client's
     * server sessions can be recorded and later killed. This is the single place the client is built.
     */
    MongoClient client(RunContext runContext, CommandListener listener) throws IllegalVariableEvaluationException {
        return MongoClients.create(
            MongoClientSettings.builder(this.clientSettings(runContext))
                .addCommandListener(listener)
                .build()
        );
    }
}
