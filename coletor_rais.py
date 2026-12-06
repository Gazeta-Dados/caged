"""
Coletor da RAIS (microdados do PDET / Ministério do Trabalho) para o Espírito Santo.

Para cada ano-base, procura no FTP:
  - o arquivo de VÍNCULOS que contém o ES (ex.: RAIS_VINC_PUB_MG_ES_RJ.7z; em anos antigos, ES2016.7z)
  - o arquivo de ESTABELECIMENTOS (ex.: RAIS_ESTAB_PUB.7z; em anos antigos, ESTB2016.7z)

O arquivo de vínculos é muito grande (vários estados juntos). Ele é lido em fluxo, direto do .7z,
e só as linhas do ES e as colunas úteis são guardadas em dados/rais/microdados/ (Parquet).

Tabelas prontas (dados/rais/):
  rais_es_vinculos_municipios.csv        vínculos ativos em 31/12 e remuneração média por município
  rais_es_vinculos_secoes.csv            o mesmo por seção da CNAE e grande grupamento
  rais_es_vinculos_perfil.csv            o mesmo por sexo, faixa etária, escolaridade e raça/cor
  rais_es_estabelecimentos_municipios.csv estabelecimentos por município

Variáveis de ambiente:
  MODO_EXECUCAO          'mensal' (padrão: checa os 2 últimos anos-base), 'historico_completo',
                         'teste_rapido' (só estabelecimentos do ano mais recente), 'apenas_tabular'
  IGNORAR_CHECKPOINT     'true' para baixar de novo anos já coletados
  ANO_INICIAL_HISTORICO  primeiro ano no modo historico_completo (padrão 2018)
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
ANO_INICIAL_HISTORICO = int(os.getenv("ANO_INICIAL_HISTORICO") or 2018)

ANO_ATUAL = datetime.now().year

CAMINHO_FTP = os.getenv("RAIS_CAMINHO_FTP", "/pdet/microdados/RAIS")

PASTA = os.path.join("dados", "rais")
PASTA_MICRO = os.path.join(PASTA, "microdados")
ARQUIVO_CONTROLE = os.path.join(PASTA, "rais_controle.json")
os.makedirs(PASTA_MICRO, exist_ok=True)

# Colunas guardadas (nomes já normalizados: sem acento, minúsculos, com _)
COLUNAS_VINCULOS = (
    "municipio", "vinculo_ativo_31_12", "tipo_vinculo", "cnae_2_0_classe", "cnae_2_0_subclasse",
    "cbo_ocupacao_2002", "sexo_trabalhador", "idade", "faixa_etaria", "escolaridade_apos_2005",
    "raca_cor", "ind_portador_defic", "tipo_defic", "qtd_hora_contr", "tempo_emprego",
    "mes_admissao", "mes_desligamento", "tipo_admissao", "motivo_desligamento",
    "vl_remun_dezembro_nom", "vl_remun_dezembro_sm", "vl_remun_media_nom", "vl_remun_media_sm",
    "tamanho_estabelecimento", "natureza_juridica", "tipo_estab", "ind_simples",
    "ind_trab_intermitente", "ind_trab_parcial", "nacionalidade",
)
COLUNAS_ESTAB = (
    "municipio", "uf", "cnae_2_0_classe", "cnae_2_0_subclasse", "qtd_vinculos_ativos",
    "qtd_vinculos_clt", "qtd_vinculos_estatutarios", "tamanho_estabelecimento", "natureza_juridica",
    "ind_rais_negativa", "ind_atividade_ano", "ind_simples", "tipo_estab",
)

# Rótulos dos códigos (dicionário de dados da RAIS). Confira no layout oficial do ano.
ROTULOS = {
    "sexo_trabalhador": {1: "Masculino", 2: "Feminino"},
    "faixa_etaria": {1: "10 a 14 anos", 2: "15 a 17 anos", 3: "18 a 24 anos", 4: "25 a 29 anos",
                     5: "30 a 39 anos", 6: "40 a 49 anos", 7: "50 a 64 anos", 8: "65 anos ou mais"},
    "escolaridade_apos_2005": {1: "Analfabeto", 2: "Até 5º ano incompleto", 3: "5º ano completo",
                               4: "6º ao 9º ano incompleto", 5: "Fundamental completo",
                               6: "Médio incompleto", 7: "Médio completo", 8: "Superior incompleto",
                               9: "Superior completo", 10: "Mestrado", 11: "Doutorado"},
    "raca_cor": {1: "Indígena", 2: "Branca", 4: "Preta", 6: "Amarela", 8: "Parda", 9: "Não identificado"},
}
NOMES_DIMENSAO = {
    "sexo_trabalhador": "Sexo",
    "faixa_etaria": "Faixa etária",
    "escolaridade_apos_2005": "Escolaridade",
    "raca_cor": "Raça/cor",
}


def caminho_micro(tipo, ano):
    return os.path.join(PASTA_MICRO, f"rais_{tipo}_es_{ano}.parquet")


# ---------------------------------------------------------------------------
# Descoberta dos arquivos no FTP
# ---------------------------------------------------------------------------

def anos_alvo():
    if MODO_EXECUCAO == "historico_completo":
        return list(range(ANO_INICIAL_HISTORICO, ANO_ATUAL))
    # A RAIS de um ano-base sai no ano seguinte (ou depois): checa os dois últimos
    return [ANO_ATUAL - 2, ANO_ATUAL - 1]


def tokens(nome):
    return set(re.split(r"[_\-.\s]+", os.path.splitext(nome.upper())[0]))


def classificar(nome):
    up = nome.upper()
    if not up.endswith(".7Z"):
        return None
    t = tokens(nome)
    if "ESTAB" in up or up.startswith("ESTB"):
        return "estabelecimentos"
    if ("VINC" in up and ({"ES", "SUDESTE"} & t)) or re.fullmatch(r"ES\d{4}\.7Z", up):
        return "vinculos"
    return None


def arquivos_do_ano(ano):
    pasta = f"{CAMINHO_FTP}/{ano}"
    achados = {"vinculos": [], "estabelecimentos": []}
    for nome in pc.listar_ftp(pasta):
        tipo = classificar(nome)
        if tipo:
            achados[tipo].append(nome)
    return pasta, achados


# ---------------------------------------------------------------------------
# Coleta
# ---------------------------------------------------------------------------

def eh_es(bloco):
    return bloco["municipio"].str.strip().str.startswith(pc.CODIGO_UF_ES)


def coletar_tipo(ano, pasta, nomes, tipo):
    colunas = COLUNAS_VINCULOS if tipo == "vinculos" else COLUNAS_ESTAB
    partes, lidas = [], 0
    for nome in nomes:
        with tempfile.TemporaryDirectory() as tmp:
            destino = os.path.join(tmp, nome)
            pc.baixar_ftp(pasta, nome, destino)
            for membro, fluxo in pc.iterar_txt_7z(destino):
                pc.log(f"   Lendo {membro}...")
                df, n = pc.ler_em_blocos(fluxo, eh_es, manter_coluna=lambda c: c in colunas)
                partes.append(df)
                lidas += n
    if not partes:
        raise ValueError("nenhum .txt encontrado nos arquivos")
    df = pd.concat(partes, ignore_index=True)
    if df.empty:
        raise ValueError("nenhuma linha do ES encontrada (a coluna Município pode ter mudado de nome)")
    df.insert(0, "ano", ano)
    pc.salvar_parquet(caminho_micro(tipo, ano), df)
    pc.log(f"   [OK] {ano} {tipo}: {len(df):,} linhas do ES de {lidas:,} lidas".replace(",", "."))
    return len(df)


def coletar():
    controle = pc.carregar_json(ARQUIVO_CONTROLE, {"arquivos": {}})
    controle.setdefault("arquivos", {})
    anos = anos_alvo()
    tipos = ["estabelecimentos"] if MODO_EXECUCAO == "teste_rapido" else ["vinculos", "estabelecimentos"]
    if MODO_EXECUCAO == "teste_rapido":
        pc.log("[RAIS] Teste rápido: só estabelecimentos do ano mais recente (vínculos são muito grandes).")

    disponiveis = []
    for ano in sorted(anos, reverse=True):
        pasta, achados = arquivos_do_ano(ano)
        if any(achados.values()):
            disponiveis.append((ano, pasta, achados))
        else:
            pc.log(f"[RAIS] {ano}: ano-base ainda não publicado no FTP.")
    if MODO_EXECUCAO == "teste_rapido":
        disponiveis = disponiveis[:1]
    if not disponiveis:
        pc.aviso_actions("Nenhum ano da RAIS encontrado no FTP. O caminho pode ter mudado.")
        return 0

    erros = 0
    for ano, pasta, achados in disponiveis:
        for tipo in tipos:
            nomes = sorted(achados[tipo])
            if not nomes:
                pc.aviso_actions(f"[RAIS] {ano}: arquivo de {tipo} com o ES não encontrado em {pasta}.")
                continue
            tamanhos = pc.tamanhos_ftp(pasta, nomes)
            chave = f"{ano}/{tipo}"
            reg = controle["arquivos"].get(chave)
            if (not IGNORAR_CHECKPOINT and reg and reg.get("tamanhos_bytes") == tamanhos
                    and os.path.exists(caminho_micro(tipo, ano))):
                pc.log(f"   -> [CHECKPOINT] RAIS {ano} {tipo} já coletada.")
                continue
            try:
                linhas = coletar_tipo(ano, pasta, nomes, tipo)
                controle["arquivos"][chave] = {
                    "ano": ano,
                    "tipo": tipo,
                    "arquivos": nomes,
                    "tamanhos_bytes": tamanhos,
                    "linhas_es": linhas,
                    "coletado_em": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                }
                controle["arquivos"] = dict(sorted(controle["arquivos"].items()))
                pc.salvar_json(ARQUIVO_CONTROLE, controle)
            except Exception as e:
                erros += 1
                pc.aviso_actions(f"[RAIS] {ano} {tipo}: {e}")
    return erros


# ---------------------------------------------------------------------------
# Tabelas agregadas
# ---------------------------------------------------------------------------

def ler_micro(tipo):
    arquivos = sorted(glob.glob(os.path.join(PASTA_MICRO, f"rais_{tipo}_es_*.parquet")))
    if not arquivos:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(a) for a in arquivos], ignore_index=True)


def codigo_int(serie):
    return pd.to_numeric(serie.astype(str).str.extract(r"(-?\d+)")[0], errors="coerce").astype("Int64")


def resumir_vinculos(df, chaves):
    g = df.groupby(chaves, dropna=False)
    t = pd.DataFrame({
        "vinculos_ativos_31_12": g["ativo"].sum(),
        "remuneracao_media_dezembro_nominal": g["rem_dez_ativos"].mean().round(2),
    }).reset_index()
    t["vinculos_ativos_31_12"] = t["vinculos_ativos_31_12"].astype(int)
    return t


def gerar_tabelas_vinculos(nomes):
    v = ler_micro("vinculos")
    if v.empty:
        pc.log("[RAIS] Sem microdados de vínculos salvos.")
        return
    v["ativo"] = (codigo_int(v["vinculo_ativo_31_12"]) == 1).astype(int)
    rem = pc.numero_br(v["vl_remun_dezembro_nom"]) if "vl_remun_dezembro_nom" in v.columns else pd.Series(float("nan"), index=v.index)
    v["rem_dez_ativos"] = rem.where((v["ativo"] == 1) & (rem > 0))
    v["codigo_municipio"] = v["municipio"].astype(str).str.strip().str[:6]

    muni = resumir_vinculos(v, ["ano", "codigo_municipio"])
    muni.insert(2, "municipio", muni["codigo_municipio"].map(nomes).fillna(""))
    pc.salvar_csv_e_json(os.path.join(PASTA, "rais_es_vinculos_municipios.csv"), muni)

    v["secao"] = v["cnae_2_0_classe"].map(pc.secao_por_cnae) if "cnae_2_0_classe" in v.columns else ""
    sec = resumir_vinculos(v, ["ano", "secao"])
    sec.insert(2, "secao_nome", sec["secao"].map(pc.SECOES_CNAE).fillna("Não identificado"))
    sec.insert(3, "grupamento", sec["secao"].map(pc.grupamento_por_secao))
    pc.salvar_csv_e_json(os.path.join(PASTA, "rais_es_vinculos_secoes.csv"), sec)

    perfis = []
    for col, rotulos in ROTULOS.items():
        if col not in v.columns:
            continue
        v["codigo"] = codigo_int(v[col])
        t = resumir_vinculos(v, ["ano", "codigo"])
        t.insert(1, "dimensao", NOMES_DIMENSAO[col])
        t.insert(3, "categoria", t["codigo"].map(lambda c: rotulos.get(int(c), "Não informado") if pd.notna(c) else "Não informado"))
        perfis.append(t)
    if perfis:
        perfil = pd.concat(perfis, ignore_index=True).sort_values(["ano", "dimensao", "codigo"]).reset_index(drop=True)
        pc.salvar_csv_e_json(os.path.join(PASTA, "rais_es_vinculos_perfil.csv"), perfil)

    total = muni.groupby("ano")["vinculos_ativos_31_12"].sum()
    for ano, n in total.items():
        pc.log(f"[RAIS] {ano}: {n:,} vínculos ativos em 31/12 no ES".replace(",", "."))


def gerar_tabelas_estabelecimentos(nomes):
    e = ler_micro("estabelecimentos")
    if e.empty:
        pc.log("[RAIS] Sem microdados de estabelecimentos salvos.")
        return
    e["codigo_municipio"] = e["municipio"].astype(str).str.strip().str[:6]
    vinc = pd.to_numeric(e.get("qtd_vinculos_ativos"), errors="coerce").fillna(0)
    e["com_vinculo"] = (vinc > 0).astype(int)
    e["vinculos"] = vinc.astype(int)
    g = e.groupby(["ano", "codigo_municipio"])
    t = pd.DataFrame({
        "estabelecimentos_declarantes": g.size(),
        "estabelecimentos_com_vinculo_ativo": g["com_vinculo"].sum(),
        "vinculos_ativos_declarados": g["vinculos"].sum(),
    }).reset_index()
    t.insert(2, "municipio", t["codigo_municipio"].map(nomes).fillna(""))
    pc.salvar_csv_e_json(os.path.join(PASTA, "rais_es_estabelecimentos_municipios.csv"), t)


def gerar_tabelas():
    nomes = pc.municipios_es(PASTA)
    gerar_tabelas_vinculos(nomes)
    gerar_tabelas_estabelecimentos(nomes)


def main():
    if MODO_EXECUCAO not in ("mensal", "historico_completo", "teste_rapido", "apenas_tabular"):
        raise SystemExit(f"MODO_EXECUCAO inválido: {MODO_EXECUCAO}")
    pc.log(f"[RAIS] Modo={MODO_EXECUCAO}")
    erros = 0 if MODO_EXECUCAO == "apenas_tabular" else coletar()
    gerar_tabelas()
    pc.log(f"[RAIS] Fim. Erros: {erros}.")


if __name__ == "__main__":
    main()
