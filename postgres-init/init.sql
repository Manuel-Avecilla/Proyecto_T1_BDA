-- Modelo de negocio: Waymo (robotaxis autónomos)
-- Una tabla por topic de Kafka. Las columnas coinciden con el JSON de cada evento
-- más ingested_at, que rellena Postgres al insertar.

-- 1) Topic: ride-requests  -> el pasajero pide un viaje desde la app
CREATE TABLE IF NOT EXISTS ride_requests (
    request_id        VARCHAR(50) PRIMARY KEY,
    rider_id          VARCHAR(50)  NOT NULL,
    city              VARCHAR(50),
    pickup_address    VARCHAR(150),
    pickup_lat        DOUBLE PRECISION,
    pickup_lon        DOUBLE PRECISION,
    dropoff_address   VARCHAR(150),
    dropoff_lat       DOUBLE PRECISION,
    dropoff_lon       DOUBLE PRECISION,
    passengers        SMALLINT,
    estimated_fare    NUMERIC(8,2),
    requested_at      TIMESTAMP    NOT NULL,
    ingested_at       TIMESTAMP DEFAULT now()
);

-- 2) Topic: ride-status  -> cambios de estado de un viaje
--    status: matched, vehicle_arriving, passenger_boarded, in_progress, completed, cancelled
CREATE TABLE IF NOT EXISTS ride_status (
    event_id          VARCHAR(50) PRIMARY KEY,
    ride_id           VARCHAR(50)  NOT NULL,
    request_id        VARCHAR(50),
    vehicle_id        VARCHAR(50),
    status            VARCHAR(30)  NOT NULL,
    eta_minutes       SMALLINT,
    cancel_reason     VARCHAR(100),
    event_ts          TIMESTAMP    NOT NULL,
    ingested_at       TIMESTAMP DEFAULT now()
);

-- 3) Topic: vehicle-telemetry  -> telemetría de cada vehículo cada pocos segundos
CREATE TABLE IF NOT EXISTS vehicle_telemetry (
    event_id          VARCHAR(50) PRIMARY KEY,
    vehicle_id        VARCHAR(50)  NOT NULL,
    ride_id           VARCHAR(50),
    lat               DOUBLE PRECISION,
    lon               DOUBLE PRECISION,
    speed_kmh         NUMERIC(5,1),
    heading_deg       SMALLINT,
    battery_pct       NUMERIC(5,1),
    autonomy_mode     VARCHAR(20),       -- autonomous, remote_assist, manual
    lidar_ok          BOOLEAN,
    camera_ok         BOOLEAN,
    radar_ok          BOOLEAN,
    event_ts          TIMESTAMP    NOT NULL,
    ingested_at       TIMESTAMP DEFAULT now()
);

-- 4) Topic: safety-events  -> eventos de seguridad y conducción
--    event_type: hard_brake, obstacle_detected, sensor_degraded,
--                remote_assistance_requested, disengagement
CREATE TABLE IF NOT EXISTS safety_events (
    event_id          VARCHAR(50) PRIMARY KEY,
    vehicle_id        VARCHAR(50)  NOT NULL,
    ride_id           VARCHAR(50),
    event_type        VARCHAR(40)  NOT NULL,
    severity          VARCHAR(10),       -- low, medium, high, critical
    description       VARCHAR(200),
    lat               DOUBLE PRECISION,
    lon               DOUBLE PRECISION,
    resolved          BOOLEAN DEFAULT FALSE,
    event_ts          TIMESTAMP    NOT NULL,
    ingested_at       TIMESTAMP DEFAULT now()
);

-- 5) Topic: payments  -> cobro del viaje
CREATE TABLE IF NOT EXISTS payments (
    payment_id        VARCHAR(50) PRIMARY KEY,
    ride_id           VARCHAR(50)  NOT NULL,
    rider_id          VARCHAR(50),
    amount            NUMERIC(8,2) NOT NULL,
    tip               NUMERIC(8,2) DEFAULT 0,
    currency          CHAR(3),
    method            VARCHAR(20),       -- card, apple_pay, google_pay, wallet
    status            VARCHAR(15),       -- approved, declined, refunded
    paid_at           TIMESTAMP    NOT NULL,
    ingested_at       TIMESTAMP DEFAULT now()
);

-- Índices útiles para las consultas de evidencias
CREATE INDEX IF NOT EXISTS idx_ride_status_ride     ON ride_status(ride_id);
CREATE INDEX IF NOT EXISTS idx_telemetry_vehicle_ts ON vehicle_telemetry(vehicle_id, event_ts);
CREATE INDEX IF NOT EXISTS idx_safety_vehicle_ts    ON safety_events(vehicle_id, event_ts);
CREATE INDEX IF NOT EXISTS idx_payments_ride        ON payments(ride_id);