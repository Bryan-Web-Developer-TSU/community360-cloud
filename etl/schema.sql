-- COMMUNITY 360 · esquema de la Fase 1 (TiDB Cloud / MySQL 8)
-- La cuarentena y la bitácora no van aquí: viven en Firestore.

CREATE TABLE IF NOT EXISTS ubicaciones (
  id_ubicacion INT AUTO_INCREMENT PRIMARY KEY,
  pais VARCHAR(60) NOT NULL,
  estado VARCHAR(80) NOT NULL,
  ciudad VARCHAR(80) NOT NULL,
  zona_horaria VARCHAR(60) NOT NULL,
  UNIQUE KEY uk_ubicacion (pais, estado, ciudad)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS canales (
  id_canal TINYINT AUTO_INCREMENT PRIMARY KEY,
  nombre VARCHAR(40) NOT NULL UNIQUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS tipos_interaccion (
  id_tipo TINYINT AUTO_INCREMENT PRIMARY KEY,
  nombre VARCHAR(40) NOT NULL UNIQUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS temas (
  id_tema TINYINT AUTO_INCREMENT PRIMARY KEY,
  nombre VARCHAR(40) NOT NULL UNIQUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS dispositivos (
  id_dispositivo TINYINT AUTO_INCREMENT PRIMARY KEY,
  nombre VARCHAR(40) NOT NULL UNIQUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS etiquetas (
  id_etiqueta INT AUTO_INCREMENT PRIMARY KEY,
  nombre VARCHAR(30) NOT NULL UNIQUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS usuarios (
  id_usuario VARCHAR(10) PRIMARY KEY,
  alias VARCHAR(60) NOT NULL UNIQUE,
  fecha_ingreso DATE NOT NULL,
  id_ubicacion INT NULL,
  latitud DECIMAL(9,6) NULL,
  longitud DECIMAL(9,6) NULL,
  rango_edad VARCHAR(15) NOT NULL,
  especie_fursona VARCHAR(40) NOT NULL,
  interes_principal VARCHAR(50) NOT NULL,
  id_canal_principal TINYINT NOT NULL,
  es_artista BOOLEAN NOT NULL DEFAULT FALSE,
  mensajes_30d INT UNSIGNED NOT NULL DEFAULT 0,
  reacciones_30d INT UNSIGNED NOT NULL DEFAULT 0,
  eventos_asistidos INT UNSIGNED NOT NULL DEFAULT 0,
  comisiones_compradas INT UNSIGNED NOT NULL DEFAULT 0,
  sentimiento_promedio DECIMAL(5,3) NOT NULL,
  ultima_actividad DATE NOT NULL,
  estatus VARCHAR(20) NOT NULL,
  consentimiento_datos BOOLEAN NOT NULL,
  es_outlier_actividad BOOLEAN NOT NULL DEFAULT FALSE,
  CONSTRAINT fk_usuario_ubicacion FOREIGN KEY (id_ubicacion) REFERENCES ubicaciones (id_ubicacion),
  CONSTRAINT fk_usuario_canal FOREIGN KEY (id_canal_principal) REFERENCES canales (id_canal),
  KEY idx_usuario_estatus (estatus),
  KEY idx_usuario_consentimiento (consentimiento_datos)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS interacciones (
  id_interaccion VARCHAR(12) PRIMARY KEY,
  id_usuario VARCHAR(10) NOT NULL,
  id_canal TINYINT NOT NULL,
  id_tipo TINYINT NOT NULL,
  id_tema TINYINT NOT NULL,
  id_dispositivo TINYINT NOT NULL,
  timestamp_utc DATETIME NOT NULL,
  texto TEXT NULL,
  sentimiento DECIMAL(4,2) NOT NULL,
  reacciones_recibidas INT UNSIGNED NOT NULL DEFAULT 0,
  origen_carga VARCHAR(10) NOT NULL DEFAULT 'etl',
  creado_en DATETIME NOT NULL,
  actualizado_en DATETIME NOT NULL,
  CONSTRAINT fk_interaccion_usuario FOREIGN KEY (id_usuario) REFERENCES usuarios (id_usuario),
  CONSTRAINT fk_interaccion_canal FOREIGN KEY (id_canal) REFERENCES canales (id_canal),
  CONSTRAINT fk_interaccion_tipo FOREIGN KEY (id_tipo) REFERENCES tipos_interaccion (id_tipo),
  CONSTRAINT fk_interaccion_tema FOREIGN KEY (id_tema) REFERENCES temas (id_tema),
  CONSTRAINT fk_interaccion_dispositivo FOREIGN KEY (id_dispositivo) REFERENCES dispositivos (id_dispositivo),
  KEY idx_interaccion_usuario (id_usuario),
  KEY idx_interaccion_canal (id_canal),
  KEY idx_interaccion_tipo (id_tipo),
  KEY idx_interaccion_tema (id_tema),
  KEY idx_interaccion_timestamp (timestamp_utc)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS interaccion_etiqueta (
  id_interaccion VARCHAR(12) NOT NULL,
  id_etiqueta INT NOT NULL,
  PRIMARY KEY (id_interaccion, id_etiqueta),
  CONSTRAINT fk_ie_interaccion FOREIGN KEY (id_interaccion) REFERENCES interacciones (id_interaccion) ON DELETE CASCADE,
  CONSTRAINT fk_ie_etiqueta FOREIGN KEY (id_etiqueta) REFERENCES etiquetas (id_etiqueta)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS admin_usuarios (
  id_admin INT AUTO_INCREMENT PRIMARY KEY,
  correo VARCHAR(120) NOT NULL UNIQUE,
  nombre VARCHAR(100) NOT NULL,
  password_hash VARCHAR(255) NOT NULL,
  rol VARCHAR(30) NOT NULL DEFAULT 'admin',
  activo BOOLEAN NOT NULL DEFAULT TRUE,
  creado_en DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
