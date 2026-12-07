package model

type MessageHeader struct {
	Key   string
	Value []byte
}

type BrokerMessage struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []MessageHeader
}
