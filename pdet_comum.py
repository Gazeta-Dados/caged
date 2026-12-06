"""
Funções compartilhadas pelos coletores do PDET (Novo CAGED e RAIS).

- Conexão ao FTP do Ministério do Trabalho com novas tentativas
- Download com verificação de tamanho
- Leitura de .7z em fluxo (sem extrair o .txt para o disco quando o 7z do sistema existe)
- Leitura em blocos com filtro (ex.: só o Espírito Santo) e seleção de colunas
- Nomes dos municípios do ES (API do IBGE, com cache) e seções da CNAE 2.0
"""

import io
import os
import re
import json
import time
import shutil
import ftplib
import tempfile
import subprocess
import unicodedata
from contextlib import contextmanager

import pandas as pd
import requests

FTP_HOST = os.getenv("PDET_FTP_HOST", "ftp.mtps.gov.br")
FTP_PORTA = int(os.getenv("PDET_FTP_PORTA", "21"))
MAX_TENTATIVAS = 5
LIMITE_ALERTA_MB = 90  # o GitHub recusa arquivos acima de 100 MB

CODIGO_UF_ES = "32"


# ---------------------------------------------------------------------------
# Mensagens
# ---------------------------------------------------------------------------

def log(msg):
    print(msg, flush=True)


def aviso_actions(msg):
    print(f"::warning::{msg}", flush=True)


# ---------------------------------------------------------------------------
# Texto e arquivos
# ---------------------------------------------------------------------------

def normalizar_chave(txt):
    sem_acento = "".join(
        c for c in unicodedata.normalize("NFD", str(txt or ""))
        if unicodedata.category(c) != "Mn"
    )
    return re.sub(r"\s+", " ", sem_acento).strip().lower()


def slug_coluna(txt):
    return re.sub(r"[^a-z0-9]+", "_", normalizar_chave(txt)).strip("_")


def nomes_unicos(valores):
    nomes = []
    for i, v in enumerate(valores):
        s = slug_coluna(v) or f"coluna_{i + 1}"
        base, n = s, 2
        while s in nomes:
            s = f"{base}_{n}"
            n += 1
        nomes.append(s)
    return nomes


def numero_br(serie):
    """'1.234,56' -> 1234.56 ; '1234.56' -> 1234.56 ; vazio -> NaN."""
    s = serie.astype(str).str.strip()
    tem_virgula = s.str.contains(",", regex=False)
    s = s.where(~tem_virgula, s.str.replace(".", "", regex=False).str.replace(",", ".", regex=False))
    return pd.to_numeric(s, errors="coerce")


def carregar_json(caminho, padrao):
    if os.path.exists(caminho):
        try:
            with open(caminho, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            log(f"   [AVISO] Falha ao ler {caminho}: {e}")
    return padrao


def salvar_json(caminho, dados):
    os.makedirs(os.path.dirname(caminho) or ".", exist_ok=True)
    with open(caminho, "w", encoding="utf-8") as f:
        json.dump(dados, f, ensure_ascii=False, indent=2)


def _alerta_tamanho(caminho):
    mb = os.path.getsize(caminho) / (1024 * 1024)
    if mb > LIMITE_ALERTA_MB:
        aviso_actions(f"{caminho} tem {mb:.1f} MB; o GitHub recusa arquivos acima de 100 MB.")


def salvar_csv(caminho, df):
    os.makedirs(os.path.dirname(caminho) or ".", exist_ok=True)
    df.to_csv(caminho, index=False, encoding="utf-8-sig")
    _alerta_tamanho(caminho)


def salvar_csv_e_json(caminho_csv, df):
    salvar_csv(caminho_csv, df)
    caminho_json = os.path.splitext(caminho_csv)[0] + ".json"
    salvar_json(caminho_json, json.loads(df.to_json(orient="records", force_ascii=False)))


def salvar_parquet(caminho, df):
    os.makedirs(os.path.dirname(caminho) or ".", exist_ok=True)
    df.to_parquet(caminho, index=False, compression="zstd")
    _alerta_tamanho(caminho)


# ---------------------------------------------------------------------------
# FTP
# ---------------------------------------------------------------------------

def conectar_ftp():
    for tentativa in range(1, MAX_TENTATIVAS + 1):
        try:
            ftp = ftplib.FTP(timeout=120)
            ftp.connect(FTP_HOST, FTP_PORTA)
            ftp.encoding = "latin-1"  # o servidor do MTE usa latin-1 em nomes com acento
            ftp.login()
            ftp.set_pasv(True)
            return ftp
        except Exception as e:
            log(f"   [AVISO] Falha ao conectar em {FTP_HOST} (tentativa {tentativa}/{MAX_TENTATIVAS}): {e}")
            if tentativa == MAX_TENTATIVAS:
                raise ConnectionError(f"Não foi possível conectar ao FTP {FTP_HOST}.") from e
            time.sleep(5 * tentativa)


@contextmanager
def sessao_ftp():
    ftp = conectar_ftp()
    try:
        yield ftp
    finally:
        try:
            ftp.quit()
        except Exception:
            pass


def listar_ftp(caminho):
    """Lista os nomes dentro de uma pasta do FTP; devolve [] se a pasta não existir."""
    for tentativa in range(1, MAX_TENTATIVAS + 1):
        try:
            with sessao_ftp() as ftp:
                ftp.cwd(caminho)
                return sorted(os.path.basename(n.rstrip("/")) for n in ftp.nlst())
        except ftplib.error_perm:
            return []
        except Exception as e:
            log(f"   [AVISO] Falha ao listar {caminho} (tentativa {tentativa}): {e}")
            if tentativa == MAX_TENTATIVAS:
                raise
            time.sleep(5 * tentativa)


def tamanhos_ftp(caminho, nomes):
    """Tamanho em bytes de cada arquivo (usado como checkpoint barato, sem baixar)."""
    with sessao_ftp() as ftp:
        ftp.cwd(caminho)
        ftp.voidcmd("TYPE I")
        tamanhos = {}
        for n in nomes:
            try:
                tamanhos[n] = ftp.size(n)
            except Exception:
                tamanhos[n] = None
        return tamanhos


def baixar_ftp(caminho, nome, destino):
    for tentativa in range(1, MAX_TENTATIVAS + 1):
        try:
            with sessao_ftp() as ftp:
                ftp.cwd(caminho)
                ftp.voidcmd("TYPE I")
                tamanho = ftp.size(nome)
                log(f"   Baixando {nome} ({(tamanho or 0) / (1024 * 1024):.1f} MB)...")
                with open(destino, "wb") as f:
                    ftp.retrbinary(f"RETR {nome}", f.write, blocksize=1 << 20)
            if tamanho and os.path.getsize(destino) != tamanho:
                raise IOError(f"download incompleto ({os.path.getsize(destino)} de {tamanho} bytes)")
            return tamanho
        except Exception as e:
            log(f"   [AVISO] Falha ao baixar {nome} (tentativa {tentativa}/{MAX_TENTATIVAS}): {e}")
            if tentativa == MAX_TENTATIVAS:
                raise
            time.sleep(10 * tentativa)


# ---------------------------------------------------------------------------
# Leitura de .7z
# ---------------------------------------------------------------------------

def _binario_7z():
    return shutil.which("7z") or shutil.which("7za") or shutil.which("7zz")


def _detectar_encoding(amostra):
    try:
        amostra[:-4].decode("utf-8")
        return "utf-8"
    except UnicodeDecodeError:
        return "latin-1"


def _membros_txt_7z(bin7z, caminho):
    saida = subprocess.run([bin7z, "l", "-slt", "-ba", caminho], capture_output=True, text=True,
                           encoding="utf-8", errors="replace", check=True).stdout
    nomes = re.findall(r"^Path = (.+)$", saida, flags=re.M)
    return [n.strip() for n in nomes if n.lower().endswith((".txt", ".csv"))]


@contextmanager
def _fluxo_7z_sistema(bin7z, caminho, membro):
    proc = subprocess.Popen([bin7z, "e", "-so", caminho, membro], stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, bufsize=1 << 20)
    try:
        bruto = proc.stdout  # já é um BufferedReader; peek() olha o início sem consumir
        encoding = _detectar_encoding(bruto.peek(1 << 16)[: 1 << 16])
        yield io.TextIOWrapper(bruto, encoding=encoding, errors="replace", newline="")
    finally:
        try:
            proc.stdout.close()
        except Exception:
            pass
        proc.kill()
        proc.wait()


def iterar_txt_7z(caminho):
    """Gera (nome_do_txt, fluxo_de_texto) para cada .txt/.csv dentro do .7z."""
    bin7z = _binario_7z()
    if bin7z:
        for membro in _membros_txt_7z(bin7z, caminho):
            with _fluxo_7z_sistema(bin7z, caminho, membro) as fluxo:
                yield membro, fluxo
        return

    import py7zr  # alternativa sem o 7z do sistema: extrai para uma pasta temporária
    with tempfile.TemporaryDirectory() as tmp:
        with py7zr.SevenZipFile(caminho, mode="r") as arq:
            membros = [n for n in arq.getnames() if n.lower().endswith((".txt", ".csv"))]
            arq.extract(path=tmp, targets=membros)
        for membro in membros:
            caminho_txt = os.path.join(tmp, membro)
            with open(caminho_txt, "rb") as f:
                encoding = _detectar_encoding(f.read(1 << 16))
            with open(caminho_txt, "r", encoding=encoding, errors="replace", newline="") as fluxo:
                yield membro, fluxo


def ler_em_blocos(fluxo, filtro, manter_coluna=None, sep=";", tamanho_bloco=500_000):
    """
    Lê um .txt delimitado em blocos, mantendo só as linhas em que filtro(bloco) é True.
    - filtro: função que recebe o DataFrame do bloco e devolve uma máscara booleana
    - manter_coluna: função que recebe o nome normalizado e diz se a coluna é guardada
    Devolve (DataFrame, total_de_linhas_lidas).
    """
    cabecalho = fluxo.readline().rstrip("\r\n")
    if not cabecalho.strip():
        raise ValueError("o arquivo veio vazio (falha ao descompactar o .7z ou arquivo corrompido)")
    nomes = nomes_unicos(cabecalho.split(sep))
    usar = [n for n in nomes if manter_coluna is None or manter_coluna(n)]

    partes, lidas = [], 0
    leitor = pd.read_csv(fluxo, sep=sep, header=None, names=nomes, usecols=usar, dtype=str, index_col=False,
                         chunksize=tamanho_bloco, on_bad_lines="skip", keep_default_na=False,
                         quoting=3)  # quoting=3: aspas são tratadas como texto
    for i, bloco in enumerate(leitor, start=1):
        lidas += len(bloco)
        filtrado = bloco[filtro(bloco)]
        if not filtrado.empty:
            partes.append(filtrado)
        if i % 10 == 0:
            log(f"      ... {lidas:,} linhas lidas".replace(",", "."))
    df = pd.concat(partes, ignore_index=True) if partes else pd.DataFrame(columns=usar)
    for c in df.columns:
        df[c] = df[c].str.strip().str.strip('"')
    return df, lidas


# ---------------------------------------------------------------------------
# Municípios do ES e CNAE
# ---------------------------------------------------------------------------

def municipios_es(pasta_cache):
    """Código IBGE de 6 dígitos -> nome do município (ES). Busca na API do IBGE e guarda cache."""
    caminho = os.path.join(pasta_cache, "municipios_es.json")
    cache = carregar_json(caminho, {})
    if len(cache) >= 78:
        return cache
    try:
        url = "https://servicodados.ibge.gov.br/api/v1/localidades/estados/32/municipios"
        dados = requests.get(url, timeout=60).json()
        mapa = {str(m["id"])[:6]: m["nome"] for m in dados}
        if len(mapa) >= 78:
            salvar_json(caminho, dict(sorted(mapa.items())))
            return mapa
    except Exception as e:
        aviso_actions(f"Não foi possível obter os nomes dos municípios no IBGE: {e}")
    return cache


SECOES_CNAE = {
    "A": "Agricultura, pecuária, produção florestal, pesca e aquicultura",
    "B": "Indústrias extrativas",
    "C": "Indústrias de transformação",
    "D": "Eletricidade e gás",
    "E": "Água, esgoto, atividades de gestão de resíduos e descontaminação",
    "F": "Construção",
    "G": "Comércio; reparação de veículos automotores e motocicletas",
    "H": "Transporte, armazenagem e correio",
    "I": "Alojamento e alimentação",
    "J": "Informação e comunicação",
    "K": "Atividades financeiras, de seguros e serviços relacionados",
    "L": "Atividades imobiliárias",
    "M": "Atividades profissionais, científicas e técnicas",
    "N": "Atividades administrativas e serviços complementares",
    "O": "Administração pública, defesa e seguridade social",
    "P": "Educação",
    "Q": "Saúde humana e serviços sociais",
    "R": "Artes, cultura, esporte e recreação",
    "S": "Outras atividades de serviços",
    "T": "Serviços domésticos",
    "U": "Organismos internacionais e outras instituições extraterritoriais",
}

# Divisões (2 primeiros dígitos da CNAE 2.0) -> seção
_FAIXAS_DIVISAO = [
    (1, 3, "A"), (5, 9, "B"), (10, 33, "C"), (35, 35, "D"), (36, 39, "E"), (41, 43, "F"),
    (45, 47, "G"), (49, 53, "H"), (55, 56, "I"), (58, 63, "J"), (64, 66, "K"), (68, 68, "L"),
    (69, 75, "M"), (77, 82, "N"), (84, 84, "O"), (85, 85, "P"), (86, 88, "Q"), (90, 93, "R"),
    (94, 96, "S"), (97, 97, "T"), (99, 99, "U"),
]


def secao_por_cnae(codigo):
    digitos = re.sub(r"\D", "", str(codigo or ""))
    if len(digitos) < 2:
        return ""
    div = int(digitos[:2])
    for ini, fim, secao in _FAIXAS_DIVISAO:
        if ini <= div <= fim:
            return secao
    return ""


def grupamento_por_secao(secao):
    """Grandes grupamentos usados nas divulgações do CAGED."""
    s = str(secao or "").strip().upper()
    if s == "A":
        return "Agropecuária"
    if s in ("B", "C", "D", "E"):
        return "Indústria"
    if s == "F":
        return "Construção"
    if s == "G":
        return "Comércio"
    if s in SECOES_CNAE:
        return "Serviços"
    return "Não identificado"
