package amqp

import (
	"context"
	"fmt"

/*
some proprietary packages
*/

	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"github.com/pkg/errors"
	"go.uber.org/zap"
)

const (
	defaultConcurrency = 5

	clientsNamespace    = namespace.Namespace("_clients")
	sTeamsCode          = "_sales_teams"
	aehAppElemQueueName = "aeh_app_elem_events"

	eventAppElemUpdated = saver.EventItemUpdateName
)

// Service сервис обработки сообщений из очереди.
type Service struct {
	DI                     *adaptor.DIContainer
	L                      *zap.Logger                         `di:"logger"`
	RabbitMQService        action.StaticRabbitMQ               `di:"rabbitmq_service"`
	HandleSalesGroupUpdate action.SalesGroupUpdateEventHandler `di:"handle_update_action"`

	cancel context.CancelFunc
}

// NewService новый amqp сервис поверх rabbitmq.
func NewService(di *adaptor.DIContainer, logger *zap.Logger) *Service {
	return &Service{
		DI:              di,
		L:               logger,
		RabbitMQService: &adaptor.RabbitMQService{RMQ: di.GetRMQConnection(), Config: *di.GetConfig(), Logger: logger},
		HandleSalesGroupUpdate: actionevent.OnSalesGroupUpdateAction{
			ShowPrevValue: actionevent.UpdateSalesGroupAction{
				Logger:  logger,
				FeedSvc: di.GetFeedService(),
				AuthSvs: di.GetAuthService(),
			},
		},
	}
}

// Start запускает сервис.
func (s *Service) Start() error {
	ctx := ctxzap.ToContext(context.Background(), s.L)
	_, s.cancel = context.WithCancel(ctx)

	if err := s.SubscribeAndListen(ctx); err != nil {
		return errors.WithStack(err)
	}

	return nil
}

// Stop остановить обработку сообщений.
func (s *Service) Stop(_ context.Context) {
	if s.cancel == nil {
		return
	}
	s.cancel()
}

// InitQueues инициализировать статические очереди для событий.
func (s *Service) InitQueues(ctx context.Context) error {
	s.L.Error("tried to init qs")

	//Подписка на события элемента приложения.
	sellGrpItem := eventbus.SimpleItem(clientsNamespace, sTeamsCode, uuid.Nil, "")
	err := s.RabbitMQService.RouteEventToQueue(ctx, eventAppElemUpdated, sellGrpItem, aehAppElemQueueName)
	if err != nil {
		return s.handleErrorInitQueue(err, aehAppElemQueueName, eventAppElemUpdated)
	}

	return nil
}

func (s *Service) SubscribeAndListen(ctx context.Context) error {
	err := s.RabbitMQService.SubscribeToEventQueue(ctx, aehAppElemQueueName, defaultConcurrency,
		func(eventCtx context.Context, event model.EventbusEvent) bool {
			if event.Event == saver.EventItemUpdateName {
				if cbErr := s.HandleSalesGroupUpdate.HandleSalesGroupUpdate(eventCtx, event); cbErr != nil {
					s.L.Error("error on HandleSalesGroupUpdate", zap.Any("event", event), zap.Error(cbErr))
				}
			}

			return true
		},
	)
	if err != nil {
		return fmt.Errorf("error on trying to listen queue: %w", err)
	}

	return nil
}

func (s *Service) handleErrorInitQueue(err error, queueName, eventName string) error {
	s.L.Error("error on trying to create queue", zap.String("queueName", queueName), zap.String("eventName", eventName))

	return fmt.Errorf("error on trying to create queue: %w", err)
}
