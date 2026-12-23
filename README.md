# webhooks-sin-duplicados

Recibe webhooks, los guarda y los procesa una sola vez. Un archivo de Python con SQLite, sin dependencias.

El que manda el webhook (una pasarela de pagos, un CRM, WhatsApp) espera respuesta en segundos y vuelve a mandar si no la recibe. Si el trabajo se hace en la misma petición, un día lento termina en dos cobros o dos mensajes a la misma persona. Aquí recibir y trabajar van aparte.

```python
from webhooks import Cola, servir, trabajar

cola = Cola("eventos.db")

# proceso 1: recibe y contesta enseguida
servir(cola, puerto=8080, secreto=b"...", clave_de=lambda e: e["id"])

# proceso 2: hace el trabajo
trabajar(cola, lambda evento: registrar_pago(evento))
```

## Qué pasa con cada evento

1. Llega con su firma HMAC. Si la firma no cuadra, 401 y no se guarda.
2. Se guarda con su clave. Si ya estaba, contesta 200 y suma uno a `veces`.
3. El trabajador lo toma y lo aparta por cinco minutos. Si el trabajador muere, vuelve a la fila.
4. Si falla, se reintenta a los 10 segundos, 1 minuto, 5 minutos, 30 minutos y 2 horas.
5. Si sigue fallando queda en `detenido` con el error escrito. `cola.revivir(clave)` lo devuelve a la fila cuando se arregla la causa.

`GET /salud` dice cuántos hay en cada estado.

La prueba que más me importa manda el mismo evento veinte veces a la vez por HTTP y comprueba que quede uno.

## Límites

Si el trabajador muere después de hacer el trabajo y antes de anotarlo, el evento se repite. Lo que haga el manejador hacia afuera debe llevar su propia clave única (la mayoría de pasarelas acepta una). Escucha en `127.0.0.1`: delante va un nginx o un Caddy con TLS.

## Pruebas

```bash
python3 -m unittest discover -s tests
```

Python 3.11 o más nuevo, sin instalar nada.

Lo escribo con Claude Code: yo defino qué tiene que pasar, lo pruebo y respondo por lo que publico. Licencia MIT.

*English: receive webhooks, dedupe by key, answer fast and process later with retries and a dead-letter state. SQLite, stdlib only.*
