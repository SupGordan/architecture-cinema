package main

import (
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestCompletePublishReturnsPartitionAndOffset(t *testing.T) {
	completion := make(chan publishResult, 1)
	completePublish([]kafka.Message{
		{Partition: 3, Offset: 42, WriterData: completion},
	}, nil)

	select {
	case result := <-completion:
		if result.partition != 3 || result.offset != 42 {
			t.Fatalf("unexpected publish result: %+v", result)
		}
	default:
		t.Fatal("publish completion was not returned")
	}
}
