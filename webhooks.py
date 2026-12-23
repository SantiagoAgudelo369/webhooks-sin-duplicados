# -*- coding: utf-8 -*-
"""Recibe webhooks, los guarda y los procesa una sola vez. Solo librería estándar.

El que manda el webhook espera respuesta en segundos y reintenta si no la recibe. Si el trabajo se hace en la misma
petición, un servicio lento termina en eventos repetidos: dos cobros, dos correos, dos citas. Aquí la petición solo
guarda el evento en SQLite y responde. Un trabajador lo procesa aparte, con reintentos, y lo repetido se reconoce por su clave.

    cola = Cola("eventos.db")
    servir(cola, puerto=8080, secreto=b"...", clave_de=lambda e: e["id"])     # en un proceso
    trabajar(cola, manejador)                                                 # en otro
"""
import hashlib
import hmac
import json
import random
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ESPERAS = (10, 60, 300, 1800, 7200)          # segundos antes de cada reintento
TOPE_CUERPO = 1_000_000


def _a_wal(db, maximo=30.0):
    """Pasar a WAL una base recién creada pide el archivo entero. Si otro proceso también la está estrenando,
    SQLite contesta «database is locked» de una vez, sin gastar el tiempo de espera: por eso se reintenta aquí."""
    limite = time.monotonic() + maximo
    while True:
        try:
            db.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as x:
            if "locked" not in str(x) or time.monotonic() > limite:
                raise
            time.sleep(random.uniform(0.001, 0.015))


class Cola:
    def __init__(self, ruta, esperas=ESPERAS, permiso=300):
        self.ruta, self.esperas, self.permiso = str(ruta), tuple(esperas), permiso
        self._hilo = threading.local()
        _a_wal(self.db)
        self.db.execute("""CREATE TABLE IF NOT EXISTS eventos (
            clave TEXT PRIMARY KEY, cuerpo TEXT NOT NULL, estado TEXT NOT NULL DEFAULT 'pendiente',
            intentos INTEGER NOT NULL DEFAULT 0, recibido REAL NOT NULL, proximo REAL NOT NULL, veces INTEGER NOT NULL DEFAULT 1, error TEXT)""")
        self.db.execute("CREATE INDEX IF NOT EXISTS por_turno ON eventos (estado, proximo)")

    @property
    def db(self):
        """Una conexión por hilo: el servidor atiende cada petición en el suyo."""
        if not hasattr(self._hilo, "db"):
            self._hilo.db = sqlite3.connect(self.ruta, timeout=30, isolation_level=None)
        return self._hilo.db

    def cerrar(self):
        if hasattr(self._hilo, "db"):
            self._hilo.db.close()
            del self._hilo.db

    def recibir(self, clave, cuerpo, ahora=None):
        """True si el evento es nuevo. Si ya estaba, solo suma una a 'veces'."""
        ahora = time.time() if ahora is None else ahora
        c = self.db.execute("INSERT INTO eventos (clave, cuerpo, recibido, proximo) VALUES (?,?,?,?) ON CONFLICT(clave) DO NOTHING",
                            (str(clave), json.dumps(cuerpo, ensure_ascii=False), ahora, ahora))
        if c.rowcount:
            return True
        self.db.execute("UPDATE eventos SET veces = veces + 1 WHERE clave=?", (str(clave),))
        return False

    def tomar(self, ahora=None):
        """Entrega el siguiente evento y lo aparta. Si el trabajador muere, vuelve a la fila cuando se vence el permiso."""
        ahora = time.time() if ahora is None else ahora
        f = self.db.execute("""UPDATE eventos SET estado='en_curso', intentos=intentos+1, proximo=? WHERE clave = (
            SELECT clave FROM eventos WHERE estado IN ('pendiente','en_curso') AND proximo<=? ORDER BY proximo, recibido LIMIT 1)
            RETURNING clave, cuerpo, intentos""", (ahora + self.permiso, ahora)).fetchall()
        return (f[0][0], json.loads(f[0][1]), f[0][2]) if f else None

    def listo(self, clave):
        self.db.execute("UPDATE eventos SET estado='listo', error=NULL WHERE clave=?", (clave,))

    def fallo(self, clave, intentos, error, ahora=None):
        """Programa el reintento, o lo deja en 'detenido' para que lo mire una persona."""
        ahora = time.time() if ahora is None else ahora
        if intentos > len(self.esperas):
            self.db.execute("UPDATE eventos SET estado='detenido', error=? WHERE clave=?", (str(error)[:500], clave))
            return "detenido"
        self.db.execute("UPDATE eventos SET estado='pendiente', proximo=?, error=? WHERE clave=?",
                        (ahora + self.esperas[intentos - 1], str(error)[:500], clave))
        return "pendiente"

    def revivir(self, clave):
        return self.db.execute("UPDATE eventos SET estado='pendiente', intentos=0, proximo=0 WHERE clave=? AND estado='detenido'", (clave,)).rowcount == 1

    def resumen(self):
        return dict(self.db.execute("SELECT estado, COUNT(*) FROM eventos GROUP BY estado").fetchall())


def paso(cola, manejador, ahora=None):
    """Procesa un evento. Devuelve su clave y cómo terminó, o None si no hay nada pendiente."""
    t = cola.tomar(ahora)
    if t is None:
        return None
    clave, cuerpo, intentos = t
    try:
        manejador(cuerpo)
    except Exception as e:  # noqa: BLE001  un evento malo no puede frenar a los demás
        return clave, cola.fallo(clave, intentos, repr(e), ahora)
    cola.listo(clave)
    return clave, "listo"


def trabajar(cola, manejador, pausa=1.0, seguir=lambda: True):
    while seguir():
        if paso(cola, manejador) is None:
            time.sleep(pausa)


def firma_valida(cuerpo, firma, secreto):
    """HMAC SHA-256 en hexadecimal, con o sin el prefijo 'sha256='. Compara en tiempo constante."""
    esperada = hmac.new(secreto, cuerpo, hashlib.sha256).hexdigest()
    return hmac.compare_digest(esperada, (firma or "").removeprefix("sha256=").strip().lower())


def crear_servidor(cola, puerto=8080, secreto=None, clave_de=None, cabecera="X-Signature", host="127.0.0.1"):
    clave_de = clave_de or (lambda e: e["id"])

    class Receptor(BaseHTTPRequestHandler):
        def _responder(self, codigo, **datos):
            b = json.dumps(datos, ensure_ascii=False).encode()
            self.send_response(codigo)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def do_GET(self):
            self._responder(200, **cola.resumen()) if self.path == "/salud" else self._responder(404)

        def do_POST(self):
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                return self._responder(400, error="Content-Length inválido")
            if not 0 < n <= TOPE_CUERPO:
                self.close_connection = True
                return self._responder(413 if n > TOPE_CUERPO else 400, error="cuerpo vacío o muy grande")
            crudo = self.rfile.read(n)
            if secreto and not firma_valida(crudo, self.headers.get(cabecera), secreto):
                return self._responder(401, error="firma inválida")
            try:
                evento = json.loads(crudo)
                clave = clave_de(evento)
            except (ValueError, KeyError, TypeError):
                return self._responder(400, error="no es JSON o le falta la clave")
            nuevo = cola.recibir(clave, evento)
            self._responder(202 if nuevo else 200, nuevo=nuevo)

        def finish(self):
            super().finish()
            cola.cerrar()                    # cada petición vive en su hilo y abre su propia conexión

        def log_message(self, *a):
            pass

    class Servidor(ThreadingHTTPServer):
        request_queue_size = 256             # el valor por defecto es 5 y una ráfaga lo llena

    return Servidor((host, puerto), Receptor)


def servir(cola, **opciones):
    crear_servidor(cola, **opciones).serve_forever()
