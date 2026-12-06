"""
Coletor do Novo CAGED (microdados do PDET / Ministério do Trabalho) para o Espírito Santo.

Para cada competência (pasta AAAAMM do FTP), baixa os três arquivos oficiais:
  CAGEDMOV  movimentações declaradas no prazo
  CAGEDFOR  movimentações declaradas fora do prazo (referentes a meses anteriores)
  CAGEDEXC  movimentações excluídas (referentes a meses anteriores)

Guarda só as linhas do ES em dados/caged/microdados/ (Parquet) e gera tabelas prontas:
  dados/caged/caged_es_mensal.csv      admissões, desligamentos e saldo do ES por mês
  dados/caged/caged_es_municipios.csv  o mesmo por município
  dados/caged/caged_es_secoes.csv      o mesmo por seção da CNAE e grande grupamento

Saldo "sem ajuste" = só CAGEDMOV (é o número da primeira divulgação do mês).
Saldo "com ajuste" = CAGEDMOV + CAGEDFOR − CAGEDEXC, somados pela competência da movimentação.

Variáveis de ambiente:
  MODO_EXECUCAO          'mensal' (padrão), 'historico_completo', 'teste_rapido', 'apenas_tabular'
  IGNORAR_CHECKPOINT     'true' para baixar de novo competências já coletadas
  ANO_INICIAL_HISTORICO  primeiro ano no modo historico_completo (padrão 2020, início do Novo CAGED)
"""

import os
import re
import glob
import tempfile
from datetime import datetime

import pandas as pd

import pdet_comum as pc

MODO_EXECUCAO = os.getenv("MODO_EXECUCAO", "mensal").strip().lower()
IGNORAR_CHECKPOINT = os.getenv("IGNORAR_CHECKPOINT", "false").strip().lower() == "true"
ANO_INICIAL_HISTORICO = int(os.getenv("ANO_INICIAL_HISTORICO") or 2020)

AGORA = datetime.now()
ANO_ATUAL = AGORA.year
MES_ATUAL = AGORA.month

CAMINHO_FTP = os.getenv("CAGED_CAMINHO_FTP", "/pdet/microdados/NOVO CAGED")
TIPOS = ["MOV", "FOR", "EXC"]

PASTA = os.path.join("dados", "caged")
PASTA_MICRO = os.path.join(PASTA, "microdados")
ARQUIVO_CONTROLE = os.path.join(PASTA, "caged_controle.json")
ARQUIVO_MENSAL = os.path.join(PASTA, "caged_es_mensal.csv")
ARQUIVO_MUNICIPIOS = os.path.join(PASTA, "caged_es_municipios.csv")
ARQUIVO_SECOES = os.path.join(PASTA, "caged_es_secoes.csv")
os.makedirs(PASTA_MICRO, exist_ok=True)

COLUNAS_NUMERICAS = ("salario", "valorsalariofixo", "horascontratuais")
COLUNAS_INTEIRAS = ("saldomovimentacao", "idade")


def caminho_micro(tipo, competencia):
    return os.path.join(PASTA_MICRO, f"caged_{tipo.lower()}_es_{competencia}.parquet")


# ---------------------------------------------------------------------------
# Descoberta das competências no FTP
# ---------------------------------------------------------------------------

def anos_alvo():
    if MODO_EXECUCAO == "historico_completo":
        return list(range(ANO_INICIAL_HISTORICO, ANO_ATUAL + 1))
    # O CAGED de dezembro sai no fim de janeiro: no começo do ano, olha também o ano anterior
    return [ANO_ATUAL - 1, ANO_ATUAL] if MES_ATUAL <= 3 else [ANO_ATUAL]


def localizar_competencias():
    competencias = []
    for ano in anos_alvo():
        nomes = pc.listar_ftp(f"{CAMINHO_FTP}/{ano}")
        achadas = sorted(n for n in nomes if re.fullmatch(rf"{ano}(0[1-9]|1[0-2])", n))
        pc.log(f"[CAGED] {ano}: {len(achadas)} competências no FTP ({', '.join(achadas) or 'nenhuma'})")
        competencias.extend(achadas)
    competencias.sort(reverse=True)
    if MODO_EXECUCAO == "teste_rapido":
        competencias = competencias[:1]
    return competencias


def arquivos_da_competencia(competencia):
    pasta = f"{CAMINHO_FTP}/{competencia[:4]}/{competencia}"
    nomes = pc.listar_ftp(pasta)
    tipos = ["MOV"] if MODO_EXECUCAO == "teste_rapido" else TIPOS
    escolhidos = {}
    for tipo in tipos:
        candidatos = [n for n in nomes if n.upper().startswith(f"CAGED{tipo}") and n.lower().endswith(".7z")]
        if candidatos:
            escolhidos[tipo] = sorted(candidatos)[-1]
    return pasta, escolhidos


# ---------------------------------------------------------------------------
# Coleta
# ---------------------------------------------------------------------------

def eh_es(bloco):
    if "uf" in bloco.columns:
        return bloco["uf"].str.strip() == pc.CODIGO_UF_ES
    return bloco["municipio"].str.strip().str.startswith(pc.CODIGO_UF_ES)


def tipar(df):
    for c in COLUNAS_NUMERICAS:
        if c in df.columns:
            df[c] = pc.numero_br(df[c])
    for c in COLUNAS_INTEIRAS:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
    return df


def coletar_arquivo(pasta, nome, tipo, competencia):
    with tempfile.TemporaryDirectory() as tmp:
        destino = os.path.join(tmp, nome)
        tamanho = pc.baixar_ftp(pasta, nome, destino)
        partes, lidas = [], 0
        for membro, fluxo in pc.iterar_txt_7z(destino):
            df, n = pc.ler_em_blocos(fluxo, eh_es)
            partes.append(df)
            lidas += n
        if not partes:
            raise ValueError(f"nenhum .txt encontrado dentro de {nome}")
    df = tipar(pd.concat(partes, ignore_index=True))
    pc.salvar_parquet(caminho_micro(tipo, competencia), df)
    pc.log(f"   [OK] {nome}: {len(df):,} linhas do ES de {lidas:,} lidas".replace(",", "."))
    return tamanho, len(df)


def coletar():
    controle = pc.carregar_json(ARQUIVO_CONTROLE, {"arquivos": {}})
    controle.setdefault("arquivos", {})
    competencias = localizar_competencias()
    if not competencias:
        pc.aviso_actions("Nenhuma competência do Novo CAGED encontrada no FTP. O caminho pode ter mudado.")
        return 0

    erros = 0
    for comp in competencias:
        pasta, arquivos = arquivos_da_competencia(comp)
        if "MOV" not in arquivos:
            pc.aviso_actions(f"[CAGED] {comp}: arquivo CAGEDMOV não encontrado em {pasta}.")
            continue
        tamanhos = pc.tamanhos_ftp(pasta, list(arquivos.values()))

        for tipo, nome in arquivos.items():
            chave = f"{comp}/{nome}"
            reg = controle["arquivos"].get(chave)
            if (not IGNORAR_CHECKPOINT and reg and reg.get("tamanho_bytes") == tamanhos.get(nome)
                    and os.path.exists(caminho_micro(tipo, comp))):
                pc.log(f"   -> [CHECKPOINT] {nome} já coletado.")
                continue
            try:
                tamanho, linhas = coletar_arquivo(pasta, nome, tipo, comp)
                controle["arquivos"][chave] = {
                    "competencia_pasta": comp,
                    "tipo": tipo,
                    "arquivo": nome,
                    "tamanho_bytes": tamanho,
                    "linhas_es": linhas,
                    "coletado_em": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                }
                controle["arquivos"] = dict(sorted(controle["arquivos"].items()))
                pc.salvar_json(ARQUIVO_CONTROLE, controle)
            except Exception as e:
                erros += 1
                pc.aviso_actions(f"[CAGED] {nome}: {e}")
    return erros


# ---------------------------------------------------------------------------
# Tabelas agregadas
# ---------------------------------------------------------------------------

def ler_micro(tipo):
    arquivos = sorted(glob.glob(os.path.join(PASTA_MICRO, f"caged_{tipo.lower()}_es_*.parquet")))
    if not arquivos:
        return pd.DataFrame()
    df = pd.concat([pd.read_parquet(a) for a in arquivos], ignore_index=True)
    df["competencia"] = df["competenciamov"].astype(str).str.replace(r"\D", "", regex=True)
    df["competencia"] = df["competencia"].str[:4] + "-" + df["competencia"].str[4:6]
    return df


def contar(df, chaves, sufixo):
    if df.empty:
        return pd.DataFrame(columns=chaves)
    saldo = pd.to_numeric(df["saldomovimentacao"], errors="coerce")
    base = df[chaves].copy()
    base[f"admissoes{sufixo}"] = (saldo == 1).astype(int)
    base[f"desligamentos{sufixo}"] = (saldo == -1).astype(int)
    base[f"saldo{sufixo}"] = saldo.fillna(0).astype(int)
    return base.groupby(chaves, dropna=False).sum().reset_index()


def montar_tabela(mov, fora, exc, chaves):
    t = contar(mov, chaves, "_sem_ajuste")
    for df, suf in ((fora, "_fora_prazo"), (exc, "_excluidas")):
        t = t.merge(contar(df, chaves, suf), on=chaves, how="outer")
    t = t.fillna(0)
    for m in ("admissoes", "desligamentos", "saldo"):
        for suf in ("_sem_ajuste", "_fora_prazo", "_excluidas"):
            if f"{m}{suf}" not in t.columns:
                t[f"{m}{suf}"] = 0
        t[f"{m}_com_ajuste"] = t[f"{m}_sem_ajuste"] + t[f"{m}_fora_prazo"] - t[f"{m}_excluidas"]
    colunas = chaves + [
        "admissoes_sem_ajuste", "desligamentos_sem_ajuste", "saldo_sem_ajuste",
        "admissoes_com_ajuste", "desligamentos_com_ajuste", "saldo_com_ajuste",
        "saldo_fora_prazo", "saldo_excluidas",
    ]
    t = t[colunas]
    for c in colunas[len(chaves):]:
        t[c] = t[c].astype(int)
    return t.sort_values(chaves).reset_index(drop=True)


def salarios_admissao(mov, chaves):
    if mov.empty or "salario" not in mov.columns:
        return pd.DataFrame(columns=chaves)
    adm = mov[(pd.to_numeric(mov["saldomovimentacao"], errors="coerce") == 1) & (mov["salario"] > 0)]
    g = adm.groupby(chaves)["salario"]
    return pd.DataFrame({
        "salario_medio_admissao_nominal": g.mean().round(2),
        "salario_mediano_admissao_nominal": g.median().round(2),
    }).reset_index()


def gerar_tabelas():
    mov, fora, exc = ler_micro("MOV"), ler_micro("FOR"), ler_micro("EXC")
    if mov.empty:
        pc.log("[CAGED] Sem microdados salvos; tabelas não geradas.")
        return

    # Competências cobertas pelos arquivos CAGEDMOV baixados (evita meses "fantasmas" vindos só de FOR/EXC)
    comps_mov = set(mov["competencia"])
    fora = fora[fora["competencia"].isin(comps_mov)] if not fora.empty else fora
    exc = exc[exc["competencia"].isin(comps_mov)] if not exc.empty else exc

    # 1. ES por mês
    mensal = montar_tabela(mov, fora, exc, ["competencia"])
    mensal = mensal.merge(salarios_admissao(mov, ["competencia"]), on="competencia", how="left")
    mensal.insert(0, "uf", "ES")
    pc.salvar_csv_e_json(ARQUIVO_MENSAL, mensal)

    # 2. Por município
    nomes = pc.municipios_es(PASTA)
    muni = montar_tabela(mov, fora, exc, ["competencia", "municipio"])
    muni = muni.merge(salarios_admissao(mov, ["competencia", "municipio"]),
                      on=["competencia", "municipio"], how="left")
    muni = muni.rename(columns={"municipio": "codigo_municipio"})
    muni.insert(2, "municipio", muni["codigo_municipio"].map(nomes).fillna(""))
    pc.salvar_csv_e_json(ARQUIVO_MUNICIPIOS, muni)

    # 3. Por seção da CNAE
    for df in (mov, fora, exc):
        if not df.empty:
            df["secao"] = df["secao"].astype(str).str.strip().str.upper()
    sec = montar_tabela(mov, fora, exc, ["competencia", "secao"])
    sec.insert(2, "secao_nome", sec["secao"].map(pc.SECOES_CNAE).fillna("Não identificado"))
    sec.insert(3, "grupamento", sec["secao"].map(pc.grupamento_por_secao))
    pc.salvar_csv_e_json(ARQUIVO_SECOES, sec)

    ultimo = mensal.iloc[-1]
    pc.log(
        f"[CAGED] Tabelas geradas: {len(mensal)} meses | último {ultimo['competencia']}: "
        f"saldo sem ajuste {ultimo['saldo_sem_ajuste']:+d}, com ajuste {ultimo['saldo_com_ajuste']:+d}"
    )


def main():
    if MODO_EXECUCAO not in ("mensal", "historico_completo", "teste_rapido", "apenas_tabular"):
        raise SystemExit(f"MODO_EXECUCAO inválido: {MODO_EXECUCAO}")
    pc.log(f"[CAGED] Modo={MODO_EXECUCAO}")
    erros = 0 if MODO_EXECUCAO == "apenas_tabular" else coletar()
    gerar_tabelas()
    pc.log(f"[CAGED] Fim. Erros: {erros}.")


if __name__ == "__main__":
    main()
