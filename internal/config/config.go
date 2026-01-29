package config

import (
	"fmt"
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	DB       DBConfig
	HTTP     HTTPConfig
	Kafka    KafkaConfig
	Services ServicesConfig
	Workers  WorkersConfig
	Tokens   TokensConfig
}

type DBConfig struct {
	Host            string
	Port            int
	User            string
	Password        string
	DBName          string
	MaxOpenConns    int `mapstructure:"max_open_conns"`
	MaxIdleConns    int `mapstructure:"max_idle_conns"`
	ConnMaxLifetime int `mapstructure:"conn_max_lifetime_minutes"`
	ConnMaxIdleTime int `mapstructure:"conn_max_idle_minutes"`
}

type HTTPConfig struct {
	Port int
}

type KafkaConfig struct {
	Brokers []string
	Topics  TopicsConfig
}

type TopicsConfig struct {
	NewUser                        string `mapstructure:"new_user"`
	BlockUser                      string `mapstructure:"block_user"`
	UnblockUser                    string `mapstructure:"unblock_user"`
	DeletedUser                    string `mapstructure:"deleted_user"`
	EndKitchenOwnerSubscription    string `mapstructure:"end_kitchen_owner_subscription"`
	EndingKitchenOwnerSubscription string `mapstructure:"ending_kitchen_owner_subscription"`
	NewKitchenOwnerSubscription    string `mapstructure:"new_kitchen_owner_subscription"`
	Audit                          string `mapstructure:"audit"`
}

type ServicesConfig struct {
	UserService    ServiceConfig
	BillingService ServiceConfig
}

type ServiceConfig struct {
	URL   string
	Token string
}

type WorkersConfig struct {
	SendEventsIntervalSeconds   int `mapstructure:"send_events_interval_seconds"`
	SendEventsBatchLimit        int `mapstructure:"send_events_batch_limit"`
	CleanupOldEventsDays        int `mapstructure:"cleanup_old_events_days"`
	SubscribeExpirationInterval int `mapstructure:"subscribe_expiration_interval_hours"`
	DaysBeforeAlertSubscription int `mapstructure:"days_before_alert_subscription"`
}

type TokensConfig struct {
	UsersService   string `mapstructure:"users_service"`
	BillingService string `mapstructure:"billing_service"`
	InternalAPI    string `mapstructure:"internal_api"`
}

func LoadConfig() (*Config, error) {
	viper.SetConfigName("application")
	viper.SetConfigType("yaml")
	viper.AddConfigPath(".")

	if err := viper.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("error reading config file: %w", err)
	}

	viper.AutomaticEnv()
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))

	setDefaults()

	var config Config
	if err := viper.Unmarshal(&config); err != nil {
		return nil, fmt.Errorf("cannot decode config: %w", err)
	}

	if err := validateConfig(&config); err != nil {
		return nil, err
	}

	return &config, nil
}

func setDefaults() {
	viper.SetDefault("db.host", "localhost")
	viper.SetDefault("db.port", 5432)
	viper.SetDefault("db.user", "postgres")
	viper.SetDefault("db.dbname", "subscribe_db")
	viper.SetDefault("db.max_open_conns", 25)
	viper.SetDefault("db.max_idle_conns", 25)
	viper.SetDefault("db.conn_max_lifetime_minutes", 5)
	viper.SetDefault("db.conn_max_idle_minutes", 1)

	viper.SetDefault("http.port", 8080)

	viper.SetDefault("kafka.brokers", []string{"localhost:9092"})
	viper.SetDefault("kafka.topics.new_user", "NewUser")
	viper.SetDefault("kafka.topics.block_user", "BlockUser")
	viper.SetDefault("kafka.topics.unblock_user", "UnBlockUser")
	viper.SetDefault("kafka.topics.deleted_user", "DeletedUser")
	viper.SetDefault("kafka.topics.end_kitchen_owner_subscription", "EndKitchenOwnerSubscription")
	viper.SetDefault("kafka.topics.ending_kitchen_owner_subscription", "EndingKitchenOwnerSubscription")
	viper.SetDefault("kafka.topics.new_kitchen_owner_subscription", "NewKitchenOwnerSubscription")
	viper.SetDefault("kafka.topics.audit", "AUDIT")

	viper.SetDefault("services.users_service.url", "users-service:50051")
	viper.SetDefault("services.billing_service.url", "http://billing-service:3000")

	viper.SetDefault("workers.send_events_interval_seconds", 30)
	viper.SetDefault("workers.send_events_batch_limit", 100)
	viper.SetDefault("workers.cleanup_old_events_days", 30)

	viper.SetDefault("tokens.users_service", "MOCHA")
	viper.SetDefault("tokens.billing_service", "SPERMA")
	viper.SetDefault("tokens.internal_api", "MAMYLYA")
}

func validateConfig(c *Config) error {
	if c.DB.Host == "" {
		return fmt.Errorf("DB_HOST is required")
	}

	if len(c.Kafka.Brokers) == 0 {
		return fmt.Errorf("KAFKA_BROKERS is required")
	}

	if c.Tokens.UsersService == "" {
		return fmt.Errorf("TOKENS_USERS_SERVICE is required (UsersService x-Token, e.g. 'MOCHA')")
	}

	if c.Tokens.BillingService == "" {
		return fmt.Errorf("TOKENS_BILLING_SERVICE is required (BillingService x-Token, e.g. 'SPERMA')")
	}

	if c.Tokens.InternalAPI == "" {
		return fmt.Errorf("TOKENS_INTERNAL_API is required (HTTP API x-Token, e.g. 'MAMYLYA')")
	}

	return nil
}
