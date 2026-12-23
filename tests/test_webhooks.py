import hashlib
import hmac
import json
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import webhooks as W  # noqa: E402

SECRETO = b"clave-de-prueba"


class ConCola(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.cola = W.Cola(Path(t.name) / "e.db", esperas=(10, 60), permiso=300)
        self.addCleanup(self.cola.cerrar)


class Fila(ConCola):
    def test_el_repetido_no_entra_dos_veces(self):
        self.assertTrue(self.cola.recibir("pago-1", {"valor": 10}, 0))
        self.assertFalse(self.cola.recibir("pago-1", {"valor": 10}, 1))
        hechos = []
        while W.paso(self.cola, hechos.append, 5):
            pass
        self.assertEqual(hechos, [{"valor": 10}])

    def test_reintenta_con_espera_y_luego_se_detiene(self):
        self.cola.recibir("a", {}, 0)

        def falla(_):
            raise OSError("el banco no contesta")
        self.assertEqual(W.paso(self.cola, falla, 0), ("a", "pendiente"))
        self.assertIsNone(W.paso(self.cola, falla, 9))
        self.assertEqual(W.paso(self.cola, falla, 10), ("a", "pendiente"))
        self.assertEqual(W.paso(self.cola, falla, 70), ("a", "detenido"))
        self.assertIsNone(W.paso(self.cola, falla, 10**9))
        self.assertTrue(self.cola.revivir("a"))
        self.assertEqual(W.paso(self.cola, lambda e: None, 10**9), ("a", "listo"))

    def test_un_evento_malo_no_frena_a_los_demas(self):
        self.cola.recibir("malo", {"x": 1}, 0)
        self.cola.recibir("bueno", {"x": 2}, 1)

        def m(e):
            if e["x"] == 1:
                raise ValueError("dato raro")
        self.assertEqual(W.paso(self.cola, m, 2), ("malo", "pendiente"))
        self.assertEqual(W.paso(self.cola, m, 2), ("bueno", "listo"))

    def test_si_el_trabajador_muere_vuelve_a_la_fila(self):
        self.cola.recibir("a", {}, 0)
        self.assertEqual(self.cola.tomar(0)[0], "a")
        self.assertIsNone(self.cola.tomar(299))
        self.assertEqual(self.cola.tomar(300)[0], "a")


class Http(ConCola):
    def setUp(self):
        super().setUp()
        self.s = W.crear_servidor(self.cola, puerto=0, secreto=SECRETO)
        threading.Thread(target=self.s.serve_forever, daemon=True).start()
        self.addCleanup(self.s.server_close)
        self.addCleanup(self.s.shutdown)

    def manda(self, crudo, firma=None):
        firma = firma if firma is not None else "sha256=" + hmac.new(SECRETO, crudo, hashlib.sha256).hexdigest()
        r = urllib.request.Request("http://127.0.0.1:%d/" % self.s.server_port, crudo, {"X-Signature": firma})
        try:
            with urllib.request.urlopen(r, timeout=10) as x:
                return x.status
        except urllib.error.HTTPError as e:
            e.close()
            return e.code

    def test_nuevo_repetido_y_rechazados(self):
        b = json.dumps({"id": "ev-1"}).encode()
        self.assertEqual([self.manda(b), self.manda(b)], [202, 200])
        self.assertEqual(self.manda(b, "sha256=00"), 401)
        self.assertEqual(self.manda(b"no es json"), 400)
        self.assertEqual(self.manda(b"{}"), 400)

    def test_veinte_a_la_vez_dejan_uno(self):
        b = json.dumps({"id": "ev-2"}).encode()
        with ThreadPoolExecutor(20) as ex:
            r = sorted(ex.map(lambda _: self.manda(b), range(20)))
        self.assertEqual(r, [200] * 19 + [202])
        self.assertEqual(self.cola.resumen(), {"pendiente": 1})

    def test_varios_procesos_estrenan_la_base_a_la_vez(self):
        codigo = ("import sys\nimport webhooks as M\nprint('listo', flush=True)\nsys.stdin.readline()\n"
                  "for ruta in sys.argv[1:]:\n    M.Cola(ruta).cerrar()")
        with tempfile.TemporaryDirectory() as d:
            rutas = [f"{d}/{n}.db" for n in range(20)]
            procesos = [subprocess.Popen([sys.executable, "-W", "ignore", "-c", codigo, *rutas], cwd=Path(__file__).resolve().parents[1], text=True,
                                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) for _ in range(6)]
            for p in procesos:
                p.stdout.readline()
            for p in procesos:
                p.stdin.write("ya\n")
                p.stdin.flush()
            self.assertEqual([p.communicate()[1] for p in procesos], [""] * 6)


if __name__ == "__main__":
    unittest.main()
