package uuid

import (
	"github.com/segmentio/ksuid"
)

func Generate() string {
	return ksuid.New().String()
}
