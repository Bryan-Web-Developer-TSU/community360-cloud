-- COMMUNITY 360 · mismo modelo de la Fase 1, en libSQL (Turso).
-- La cuarentena y la bitácora siguen en Firestore.

CREATE TABLE IF NOT EXISTS ubicaciones (
  id_ubicacion INTEGER PRIMARY KEY,
  pais TEXT NOT NULL,
  estado TEXT NOT NULL,
  ciudad TEXT NOT NULL,
  zona_horaria TEXT NOT NULL,
  UNIQUE (pais, estado, ciudad)
);

CREATE TABLE IF NOT EXISTS canales (
  id_canal INTEGER PRIMARY KEY,
  nombre TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS tipos_interaccion (
  id_tipo INTEGER PRIMARY KEY,
  nombre TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS temas (
  id_tema INTEGER PRIMARY KEY,
  nombre TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dispositivos (
  id_dispositivo INTEGER PRIMARY KEY,
  nombre TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS etiquetas (
  id_etiqueta INTEGER PRIMARY KEY,
  nombre TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS usuarios (
  id_usuario TEXT PRIMARY KEY,
  alias TEXT NOT NULL UNIQUE,
  fecha_ingreso TEXT NOT NULL,
  id_ubicacion INTEGER NULL,
  latitud REAL NULL,
  longitud REAL NULL,
  rango_edad TEXT NOT NULL,
  especie_fursona TEXT NOT NULL,
  interes_principal TEXT NOT NULL,
  id_canal_principal INTEGER NOT NULL,
  es_artista INTEGER NOT NULL DEFAULT 0,
  mensajes_30d INTEGER NOT NULL DEFAULT 0,
  reacciones_30d INTEGER NOT NULL DEFAULT 0,
  eventos_asistidos INTEGER NOT NULL DEFAULT 0,
  comisiones_compradas INTEGER NOT NULL DEFAULT 0,
  sentimiento_promedio REAL NOT NULL,
  ultima_actividad TEXT NOT NULL,
  estatus TEXT NOT NULL,
  consentimiento_datos INTEGER NOT NULL,
  es_outlier_actividad INTEGER NOT NULL DEFAULT 0,
  CONSTRAINT fk_usuario_ubicacion FOREIGN KEY (id_ubicacion) REFERENCES ubicaciones (id_ubicacion),
  CONSTRAINT fk_usuario_canal FOREIGN KEY (id_canal_principal) REFERENCES canales (id_canal)
);

CREATE INDEX IF NOT EXISTS idx_usuario_estatus ON usuarios (estatus);
CREATE INDEX IF NOT EXISTS idx_usuario_consentimiento ON usuarios (consentimiento_datos);

CREATE TABLE IF NOT EXISTS interacciones (
  id_interaccion TEXT PRIMARY KEY,
  id_usuario TEXT NOT NULL,
  id_canal INTEGER NOT NULL,
  id_tipo INTEGER NOT NULL,
  id_tema INTEGER NOT NULL,
  id_dispositivo INTEGER NOT NULL,
  timestamp_utc TEXT NOT NULL,
  texto TEXT NULL,
  sentimiento REAL NOT NULL,
  reacciones_recibidas INTEGER NOT NULL DEFAULT 0,
  origen_carga TEXT NOT NULL DEFAULT 'etl',
  creado_en TEXT NOT NULL,
  actualizado_en TEXT NOT NULL,
  CONSTRAINT fk_interaccion_usuario FOREIGN KEY (id_usuario) REFERENCES usuarios (id_usuario),
  CONSTRAINT fk_interaccion_canal FOREIGN KEY (id_canal) REFERENCES canales (id_canal),
  CONSTRAINT fk_interaccion_tipo FOREIGN KEY (id_tipo) REFERENCES tipos_interaccion (id_tipo),
  CONSTRAINT fk_interaccion_tema FOREIGN KEY (id_tema) REFERENCES temas (id_tema),
  CONSTRAINT fk_interaccion_dispositivo FOREIGN KEY (id_dispositivo) REFERENCES dispositivos (id_dispositivo)
);

CREATE INDEX IF NOT EXISTS idx_interaccion_usuario ON interacciones (id_usuario);
CREATE INDEX IF NOT EXISTS idx_interaccion_canal ON interacciones (id_canal);
CREATE INDEX IF NOT EXISTS idx_interaccion_tipo ON interacciones (id_tipo);
CREATE INDEX IF NOT EXISTS idx_interaccion_tema ON interacciones (id_tema);
CREATE INDEX IF NOT EXISTS idx_interaccion_timestamp ON interacciones (timestamp_utc);

CREATE TABLE IF NOT EXISTS interaccion_etiqueta (
  id_interaccion TEXT NOT NULL,
  id_etiqueta INTEGER NOT NULL,
  PRIMARY KEY (id_interaccion, id_etiqueta),
  CONSTRAINT fk_ie_interaccion FOREIGN KEY (id_interaccion) REFERENCES interacciones (id_interaccion) ON DELETE CASCADE,
  CONSTRAINT fk_ie_etiqueta FOREIGN KEY (id_etiqueta) REFERENCES etiquetas (id_etiqueta)
);

CREATE TABLE IF NOT EXISTS admin_usuarios (
  id_admin INTEGER PRIMARY KEY,
  correo TEXT NOT NULL UNIQUE,
  nombre TEXT NOT NULL,
  password_hash TEXT NOT NULL,
  rol TEXT NOT NULL DEFAULT 'admin',
  activo INTEGER NOT NULL DEFAULT 1,
  creado_en TEXT NOT NULL
);
