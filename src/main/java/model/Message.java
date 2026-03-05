package model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Getter;
import lombok.ToString;

@Getter
@ToString
public class Message {
    private final String id;
    private final String content;
    private final long timestamp;

    @JsonCreator
    public Message(
            @JsonProperty("id") String id,
            @JsonProperty("content") String content,
            @JsonProperty("timestamp") long timestamp) {
        this.id = id;
        this.content = content;
        this.timestamp = timestamp;
    }
}
