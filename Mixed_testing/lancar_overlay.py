#!/usr/bin/env python3
"""Lança, pára e inspeciona todos os nós do CORE de uma só vez.

Corre na máquina anfitriã (fora dos nós), como root, com a simulação do CORE
a executar. Usa o 'vcmd' do CORE para executar comandos dentro de cada nó.

  sudo python3 lancar_overlay.py start  cenario2.json            # só o overlay
  sudo python3 lancar_overlay.py start  cenario3.json --ott --bootstrapper n16   # overlay + routing + vídeo
  sudo python3 lancar_overlay.py status cenario2.json            # quem está vivo
  sudo python3 lancar_overlay.py logs   cenario2.json Node1        # últimas linhas
  sudo python3 lancar_overlay.py logs   cenario2.json Node1 -f     # seguir em direto
  sudo python3 lancar_overlay.py cmd    cenario3.json n10 routes   # escreve um comando na consola do nó
  sudo python3 lancar_overlay.py stop   cenario2.json Node2        # mata um nó (queda brusca)
  sudo python3 lancar_overlay.py stop   cenario2.json              # pára todos

Modo --ott (arranca o ott.py em vez do overlay simples)
  Cada nó corre "python3 ott.py --id X --port P" a partir da raiz do repositório. Quem serve e quem vê
  vídeo vem do campo opcional "roles" do JSON do cenário (o bootstrapper ignora-o):

    "roles": {
      "n16": {"serve": ["video1=streaming/videos/movie.Mjpeg", "video2=streaming/videos/movie2.Mjpeg"]},
      "n17": {"watch": ["n16/video1"]},
      "n19": {"watch": ["n20/video1"], "gui": true}
    }

  Nós sem entrada em "roles" só encaminham. Quem tem "watch" arranca com --no-gui, a não ser que
  tenha "gui": true (a janela só abre se o nó tiver acesso ao ecrã).

Consola dos nós
  Cada nó lê a consola de um FIFO (logs/<nó>.in), por isso o comando 'cmd' escreve lá e mostra o que
  o nó respondeu no log. Serve para 'vizinhos', 'registo', 'msg ...' (overlay) e 'neighbors', 'routes',
  'ping' (ott.py). Os nós correm com python3 -u, por isso a resposta aparece logo no log.

Opções úteis:
  --imprimir              só mostra os comandos, não executa nada
  --sessao /tmp/pycore.1  pasta da sessão (por omissão a mais recente)
  --bootstrapper Server   ID do nó que faz de bootstrapper (por omissão Server)
  --mapa Node=node        quando o nome no CORE difere do ID no JSON (Cenário 1)
  --ott-args "--metric hops"   argumentos extra para todos os ott.py
"""
import argparse
import errno
import glob
import json
import os
import shlex
import shutil
import subprocess
import sys
import time

AQUI = os.path.dirname(os.path.abspath(__file__))


def sessao_mais_recente():
    dirs = [d for d in glob.glob("/tmp/pycore.*") if os.path.isdir(d)]
    return max(dirs, key=os.path.getmtime) if dirs else None


class Lancador:
    def __init__(self, args):
        self.args = args
        with open(args.cenario, encoding="utf-8") as f:
            cfg = json.load(f)
        self.nodes = cfg["nodes"]
        self.roles = cfg.get("roles", {})
        if args.acao == "start" and args.bootstrapper not in self.nodes:
            sys.exit(f"ERRO: bootstrapper '{args.bootstrapper}' não existe em {args.cenario}")
        for nid in self.roles:
            if nid not in self.nodes:
                sys.exit(f"ERRO: 'roles' refere o nó desconhecido '{nid}'")
        self.mapa = dict(m.split("=", 1) for m in args.mapa)
        self.cenario = os.path.abspath(args.cenario)
        self.script = os.path.abspath(args.ott_script if args.ott else args.script)
        self.raiz = os.path.abspath(args.root)
        self.logs = os.path.abspath(args.logs)
        self.sessao = args.sessao or sessao_mais_recente()
        if not self.sessao and not args.imprimir:
            sys.exit("ERRO: não encontrei /tmp/pycore.* (a simulação está a correr? usa --sessao)")
        if args.acao == "start" and not os.path.isfile(self.script):
            sys.exit(f"ERRO: não encontrei {self.script} (usa {'--ott-script' if args.ott else '--script'})")
        if not args.imprimir and not shutil.which(args.vcmd):
            sys.exit(f"ERRO: '{args.vcmd}' não encontrado (corre como root no PC onde está o CORE, "
                     "ou usa --imprimir)")

    # ----------------------------------------------------------- utilitários
    def nome_core(self, nid):
        return self.mapa.get(nid, nid)

    def pidfile(self, nid):
        return os.path.join(self.logs, f"{nid}.pid")

    def logfile(self, nid):
        return os.path.join(self.logs, f"{nid}.log")

    def fifo(self, nid):
        return os.path.join(self.logs, f"{nid}.in")

    def selecionar(self, escolhidos):
        if not escolhidos:
            return list(self.nodes)
        for n in escolhidos:
            if n not in self.nodes:
                sys.exit(f"ERRO: nó '{n}' não existe no cenário. Nós: {', '.join(self.nodes)}")
        return escolhidos

    def no_cmd(self, nid, comando):
        """Executa 'comando' (shell) dentro do nó. Devolve (código, saída)."""
        alvo = os.path.join(self.sessao or "/tmp/pycore.X", self.nome_core(nid))
        cmd = [self.args.vcmd, "-c", alvo, "--", "sh", "-c", comando]
        if self.args.imprimir:
            print(" ".join(shlex.quote(c) for c in cmd))
            return 0, ""
        r = subprocess.run(cmd, capture_output=True, text=True)
        return r.returncode, (r.stdout + r.stderr).strip()

    # ----------------------------------------------------------- ações
    def comando_no(self, nid):
        n = self.nodes[nid]
        if self.args.ott:
            base = f"python3 -u {shlex.quote(self.script)} --id {nid} --port {n['port']}"
        else:
            base = f"python3 -u {shlex.quote(self.script)} --id {nid} --porta {n['port']}"
        if nid == self.args.bootstrapper:
            base += f" --config {shlex.quote(self.cenario)}"
        else:
            b = self.nodes[self.args.bootstrapper]
            base += f" --bootstrapper {b['ip']}:{b['port']}"
        if self.args.ott:
            papel = self.roles.get(nid, {})
            for s in papel.get("serve", []):
                base += f" --serve {shlex.quote(s)}"
            for w in papel.get("watch", []):
                base += f" --watch {shlex.quote(w)}"
            if papel.get("watch") and not papel.get("gui", False):
                base += " --no-gui"
            if self.args.ott_args:
                base += f" {self.args.ott_args}"
        return base

    def start(self, escolhidos):
        os.makedirs(self.logs, exist_ok=True)
        ordem = self.selecionar(escolhidos)
        # o bootstrapper primeiro, para os outros se poderem registar logo
        ordem.sort(key=lambda n: n != self.args.bootstrapper)
        for nid in ordem:
            f, lg, pf = (shlex.quote(self.fifo(nid)), shlex.quote(self.logfile(nid)),
                         shlex.quote(self.pidfile(nid)))
            # stdin = FIFO aberto para leitura e escrita (<>): nunca dá EOF e não fica nenhum processo órfão
            run = (f"rm -f {f}; mkfifo {f}; cd {shlex.quote(self.raiz)}; "
                   f"nohup {self.comando_no(nid)} <>{f} >{lg} 2>&1 & "
                   f"echo $! > {pf}")
            cod, out = self.no_cmd(nid, run)
            print(f"{'OK  ' if cod == 0 else 'ERRO'} {nid:<8} (nó CORE '{self.nome_core(nid)}') {out}")
            if nid == self.args.bootstrapper and not self.args.imprimir:
                time.sleep(1.0)
        print(f"\nLogs em {self.logs}/<nó>.log  (ex: tail -f {self.logfile(ordem[-1])})")

    def vivo(self, nid):
        cod, _ = self.no_cmd(nid, f"kill -0 $(cat {shlex.quote(self.pidfile(nid))}) 2>/dev/null")
        return cod == 0

    def status(self, escolhidos):
        for nid in self.selecionar(escolhidos):
            print(f"{nid:<8} {'a correr' if self.vivo(nid) else 'parado'}")

    def stop(self, escolhidos):
        for nid in self.selecionar(escolhidos):
            pf = shlex.quote(self.pidfile(nid))
            cod, _ = self.no_cmd(nid, f"kill $(cat {pf}) 2>/dev/null && rm -f {pf}")
            if cod == 0 and not self.args.imprimir:
                try:
                    os.unlink(self.fifo(nid))
                except OSError:
                    pass
            print(f"{nid:<8} {'terminado (SIGTERM, sem LEAVE)' if cod == 0 else 'já não estava a correr'}")

    def mostrar_logs(self, nid, seguir):
        self.selecionar([nid])
        cmd = ["tail", "-f", self.logfile(nid)] if seguir else ["tail", "-n", "40", self.logfile(nid)]
        if self.args.imprimir:
            print(" ".join(cmd))
            return
        try:
            subprocess.run(cmd)
        except KeyboardInterrupt:
            pass

    def comando_consola(self, nid, linha):
        """Escreve 'linha' na consola do nó (FIFO) e mostra o que o nó acrescentou ao log."""
        self.selecionar([nid])
        if self.args.imprimir:
            print(f"echo {shlex.quote(linha)} > {self.fifo(nid)}")
            return
        log = self.logfile(nid)
        antes = os.path.getsize(log) if os.path.exists(log) else 0
        try:
            fd = os.open(self.fifo(nid), os.O_WRONLY | os.O_NONBLOCK)
        except OSError as e:
            if e.errno in (errno.ENXIO, errno.ENOENT):
                sys.exit(f"ERRO: o nó {nid} não está a correr (ou foi lançado sem consola)")
            raise
        try:
            os.write(fd, (linha + "\n").encode("utf-8"))
        finally:
            os.close(fd)
        time.sleep(self.args.espera)
        with open(log, "rb") as f:
            f.seek(antes)
            print(f.read().decode("utf-8", errors="replace"), end="")


def main():
    ap = argparse.ArgumentParser(description="Lança os nós do CORE de uma só vez",
                                 formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog=__doc__)
    ap.add_argument("acao", choices=["start", "stop", "status", "logs", "cmd"])
    ap.add_argument("cenario", help="ficheiro JSON do cenário (ex: cenario2.json)")
    ap.add_argument("nos", nargs="*", help="nós a que se aplica (por omissão todos); em 'cmd': nó e comando")
    ap.add_argument("-f", dest="seguir", action="store_true", help="logs: seguir em direto")
    ap.add_argument("--script", default=os.path.join(AQUI, "no_ott_mixed.py"),
                    help="overlay simples (por omissão no_ott_mixed.py ao lado deste ficheiro)")
    ap.add_argument("--ott", action="store_true", help="arrancar o ott.py (overlay + routing + vídeo)")
    ap.add_argument("--ott-script", default=os.path.join(AQUI, "..", "ott.py"), help="caminho do ott.py")
    ap.add_argument("--ott-args", default="", help="argumentos extra para todos os ott.py")
    ap.add_argument("--root", default=os.path.join(AQUI, ".."),
                    help="pasta de trabalho dos nós (raiz do repositório; os caminhos dos vídeos são relativos a ela)")
    ap.add_argument("--logs", default=os.path.join(AQUI, "logs"), help="pasta dos logs, pids e FIFOs")
    ap.add_argument("--sessao", help="pasta da sessão CORE (por omissão a mais recente em /tmp/pycore.*)")
    ap.add_argument("--bootstrapper", default="Server", help="ID do bootstrapper (por omissão Server)")
    ap.add_argument("--mapa", nargs="*", default=[], metavar="ID=NOME_CORE",
                    help="ID do JSON -> nome do nó no CORE, se forem diferentes")
    ap.add_argument("--vcmd", default="vcmd", help="comando vcmd do CORE")
    ap.add_argument("--espera", type=float, default=0.8, help="cmd: segundos a esperar pela resposta do nó")
    ap.add_argument("--imprimir", action="store_true", help="só mostrar os comandos")
    args = ap.parse_args()

    lanc = Lancador(args)
    if args.acao == "start":
        lanc.start(args.nos)
    elif args.acao == "stop":
        lanc.stop(args.nos)
    elif args.acao == "status":
        lanc.status(args.nos)
    elif args.acao == "logs":
        if len(args.nos) != 1:
            sys.exit("ERRO: 'logs' precisa de exatamente um nó")
        lanc.mostrar_logs(args.nos[0], args.seguir)
    else:
        if len(args.nos) < 2:
            sys.exit("ERRO: uso: cmd <cenario> <nó> <comando...>   (ex: cmd cenario3.json n10 routes)")
        lanc.comando_consola(args.nos[0], " ".join(args.nos[1:]))


if __name__ == "__main__":
    main()
