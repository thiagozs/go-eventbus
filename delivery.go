package eventbus

import "time"

// DeliveryPolicy controla reentrega e dead letter nos transportes de broker
type DeliveryPolicy struct {
	MaxDeliveries   int           // entregas antes da dead letter (default: 5)
	RedeliveryDelay time.Duration // espera antes de reentregar (default: 1s)
	AckTimeout      time.Duration // prazo do handler (default: 30s)
	// OnDeadLetter é chamado depois que o evento foi gravado na dead letter
	// do broker (opcional)
	OnDeadLetter func(group string, e Envelope, err error)
}
