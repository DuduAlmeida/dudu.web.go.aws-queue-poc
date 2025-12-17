package services

import "go.uber.org/fx"

var Module = fx.Module("worker",
	fx.Provide(NewMessageService),
)
