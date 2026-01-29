package app

import (
	"TZ1/internal/clients"
	appConfig "TZ1/internal/config"
	"TZ1/internal/job"
	"TZ1/internal/models"
	"TZ1/internal/repository"
	"TZ1/internal/repository/transactor"
	"TZ1/internal/service"
	"TZ1/pkg/db"
	appHTTP "TZ1/pkg/http"
	appKafka "TZ1/pkg/kafka"
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gorm.io/gorm"
)

type App struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	cfg    *appConfig.Config

	gormDB     *gorm.DB
	dbProvider transactor.DBProvider

	planRepo         repository.PlanRepository
	subscriptionRepo repository.SubscriptionRepository
	userRepo         repository.UserRepository
	eventRepo        repository.EventRepository

	userClient    clients.UserClient
	billingClient *clients.HTTPBillingClient

	subscriptionCreator *service.SubscriptionCreator
	userService         *service.UserService
	eventService        *service.EventService

	kitchenProducer *appKafka.Producer
	auditProducer   *appKafka.Producer
	endingProducer  *appKafka.Producer
	endProducer     *appKafka.Producer

	newUserConsumer     *appKafka.Consumer
	blockUserConsumer   *appKafka.Consumer
	unblockUserConsumer *appKafka.Consumer
	deletedUserConsumer *appKafka.Consumer

	subscribeWorker *job.SubscriptionExpirationWorker

	httpServer *appHTTP.Server
}

func NewApp() (*App, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg, err := appConfig.LoadConfig()
	if err != nil {
		cancel()
		return nil, err
	}

	gormDB, err := db.NewPostgresDB(cfg.DB)
	if err != nil {
		cancel()
		return nil, err
	}

	dbProvider := transactor.New(gormDB)
	planRepo := repository.NewPlanRepository(dbProvider)
	subscriptionRepo := repository.NewSubscriptionRepo(dbProvider)
	userRepo := repository.NewUserRepository(dbProvider)
	eventRepo := repository.NewEventRepository(dbProvider)

	userClient, err := clients.NewUserClient(cfg.Services.UserService.URL, cfg.Tokens.UsersService)
	if err != nil {
		return nil, err
	}

	billingClient := clients.NewHTTPBillingClient(cfg.Services.BillingService.URL, cfg.Tokens.BillingService)

	subscriptionCreator := service.NewSubscriptionCreator(
		userRepo,
		planRepo,
		subscriptionRepo,
		eventRepo,
		userClient,
		billingClient,
	)

	userService := service.NewUserService(userRepo, subscriptionRepo, eventRepo)

	kitchenProducer := appKafka.NewProducer(cfg.Kafka.Brokers, "NewKitchenOwnerSubscription")
	auditProducer := appKafka.NewProducer(cfg.Kafka.Brokers, "AUDIT")
	endingProducer := appKafka.NewProducer(cfg.Kafka.Brokers, cfg.Kafka.Topics.EndingKitchenOwnerSubscription)
	endProducer := appKafka.NewProducer(cfg.Kafka.Brokers, cfg.Kafka.Topics.EndKitchenOwnerSubscription)

	eventService := service.NewEventService(
		eventRepo,
		subscriptionRepo,
		kitchenProducer,
		auditProducer,
		endingProducer,
		endProducer,
		cfg.Workers.SendEventsIntervalSeconds,
		cfg.Workers.SendEventsBatchLimit,
		cfg.Workers.CleanupOldEventsDays,
	)

	newUserConsumer := appKafka.NewConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topics.NewUser, "subscribe-service-new-user")
	blockUserConsumer := appKafka.NewConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topics.BlockUser, "subscribe-service-block-user")
	unblockUserConsumer := appKafka.NewConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topics.UnblockUser, "subscribe-service-unblock-user")
	deletedUserConsumer := appKafka.NewConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topics.DeletedUser, "subscribe-service-deleted-user")

	subExpireWorker := job.NewSubscriptionExpirationWorker(dbProvider, subscriptionRepo, eventRepo, job.ExpirationConfig{
		CheckInterval:   time.Duration(cfg.Workers.SubscribeExpirationInterval) * time.Hour,
		DaysBeforeAlert: cfg.Workers.DaysBeforeAlertSubscription,
	})

	httpServer := appHTTP.NewServer(cfg, planRepo, subscriptionRepo, subscriptionCreator)

	return &App{
		ctx:        ctx,
		cancel:     cancel,
		cfg:        cfg,
		gormDB:     gormDB,
		dbProvider: dbProvider,

		planRepo:         planRepo,
		subscriptionRepo: subscriptionRepo,
		userRepo:         userRepo,
		eventRepo:        eventRepo,

		userClient:    userClient,
		billingClient: billingClient,

		subscriptionCreator: subscriptionCreator,
		userService:         userService,
		eventService:        eventService,

		kitchenProducer: kitchenProducer,
		auditProducer:   auditProducer,
		endingProducer:  endingProducer,
		endProducer:     endProducer,

		newUserConsumer:     newUserConsumer,
		blockUserConsumer:   blockUserConsumer,
		unblockUserConsumer: unblockUserConsumer,
		deletedUserConsumer: deletedUserConsumer,

		subscribeWorker: subExpireWorker,

		httpServer: httpServer,
	}, nil
}

func (a *App) Run() error {
	a.eventService.RunAll(a.ctx)

	a.startConsumer(a.newUserConsumer, func(ctx context.Context, msg []byte) error {
		var m models.NewUserMassage
		if err := json.Unmarshal(msg, &m); err != nil {
			return err
		}
		return a.userService.HandleNewUser(ctx, m)
	})

	a.startConsumer(a.blockUserConsumer, func(ctx context.Context, msg []byte) error {
		var m models.BlockUserMessage
		if err := json.Unmarshal(msg, &m); err != nil {
			return err
		}
		return a.userService.HandleBlockUser(ctx, m)
	})

	a.startConsumer(a.unblockUserConsumer, func(ctx context.Context, msg []byte) error {
		var m models.UnblockUserMessage
		if err := json.Unmarshal(msg, &m); err != nil {
			return err
		}
		return a.userService.HandleUnblockUser(ctx, m)
	})

	a.startConsumer(a.deletedUserConsumer, func(ctx context.Context, msg []byte) error {
		var m models.DeletedUserMessage
		if err := json.Unmarshal(msg, &m); err != nil {
			return err
		}
		return a.userService.HandleDeletedUser(ctx, m)
	})

	a.subscribeWorker.Run(a.ctx)

	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		log.Printf("starting HTTP server on port %d", a.cfg.HTTP.Port)
		if err := a.httpServer.Run(); err != nil {
			log.Printf("HTTP server stopped with error: %v", err)
			a.cancel()
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-sigChan:
		log.Println("Received shutdown signal")
	case <-a.ctx.Done():
		log.Println("Context cancelled")
	}

	a.Shutdown()

	return nil
}

func (a *App) startConsumer(consumer *appKafka.Consumer, handler func(ctx context.Context, msg []byte) error) {
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		err := consumer.Consume(a.ctx, handler)
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("Consumer stopped with error: %v", err)
		}
	}()
}

func (a *App) Shutdown() {
	log.Println("Starting graceful shutdown...")

	a.cancel()

	done := make(chan struct{})
	go func() {
		a.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Println("All goroutines stopped")
	}

	log.Println("Closing resources...")

	if a.newUserConsumer != nil {
		a.newUserConsumer.Close()
	}
	if a.blockUserConsumer != nil {
		a.blockUserConsumer.Close()
	}
	if a.unblockUserConsumer != nil {
		a.unblockUserConsumer.Close()
	}
	if a.deletedUserConsumer != nil {
		a.deletedUserConsumer.Close()
	}

	if a.kitchenProducer != nil {
		a.kitchenProducer.Close()
	}
	if a.auditProducer != nil {
		a.auditProducer.Close()
	}
	if a.endingProducer != nil {
		a.endingProducer.Close()
	}
	if a.endProducer != nil {
		a.endProducer.Close()
	}

	log.Println("Shutdown completed")
}
