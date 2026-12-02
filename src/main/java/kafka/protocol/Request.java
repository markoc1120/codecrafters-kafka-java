package kafka.protocol;

public record Request(RequestHeader requestHeader, RequestBody body) {}
