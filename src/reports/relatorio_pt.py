"""
Geração de relatórios HTML nativos em pt-BR, direto do data mart (Postgres).
Não depende do ydata-profiling nem do DuckDB: funciona pra qualquer execução
já persistida, de qualquer motor (`dim_execucao.ferramenta`).

Dois níveis, pensados pra públicos diferentes:
  - executivo: resumo de uma página: score final, variação, principais
    problemas. Pra quem só quer saber "essa base está boa ou não".
  - detalhado: tabela completa por coluna (todas as dimensões de score),
    todos os alertas/regras aplicados, correlações fortes e amostra de
    duplicatas. Pra quem vai investigar a fundo.
"""

import html
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import text
from sqlalchemy.engine import Engine

from quality.system_alerts import SEPARADOR_EVIDENCIA_CONCLUSAO


def _separar_evidencia_conclusao(mensagem: Optional[str]) -> Tuple[str, str]:
    """Separa o campo `mensagem` (fato_regra_aplicada) em (evidência técnica,
    possível conclusão), quando o alerta foi gerado com as duas partes
    marcadas (ver system_alerts.py). Mensagens de regra de usuário, que não
    usam esse separador, caem inteiras na evidência, sem conclusão."""
    if not mensagem:
        return "", ""
    partes = mensagem.split(SEPARADOR_EVIDENCIA_CONCLUSAO, 1)
    if len(partes) == 2:
        return partes[0], partes[1]
    return mensagem, ""

CORES_CLASSIFICACAO = {
    "Ótimo": ("#f5c84b", "#352b0f"),
    "Regular": ("#aeb4c0", "#262a33"),
    "Crítico": ("#ff8a65", "#3a1f16"),
}

# Legenda de cada alerta automático do sistema (ver system_alerts.py), reaproveitando
# a mesma interpretação em linguagem simples usada ao gerar o alerta. A tabela-pivô
# (ver _tabela_pivot_alertas) só recebe regras origem='sistema' — regras de usuário
# (Streamlit) continuam no formato antigo, em seção separada.
_LEGENDA_ALERTAS_SISTEMA = {
    "cardinalidade_muito_alta": (
        "quase todo valor da coluna é distinto, um padrão típico de identificador "
        "(CPF, ID, hash) e não de um atributo a ser comparado entre registros."
    ),
    "correlacao_alta": (
        "as duas colunas tendem a variar juntas e podem estar repetindo a mesma "
        "informação (redundância, repetição); vale avaliar se é necessário manter as duas."
    ),
    "distorcao_estatistica": (
        "a distribuição da coluna é puxada por valores bem diferentes da maioria "
        "(assimetria); comum em campos monetários ou de quantidade, vale checar se os "
        "valores extremos são reais ou erro de digitação."
    ),
    "curtose_extrema": (
        "há mais valores muito acima ou muito abaixo da média do que o esperado, "
        "indicando possíveis outliers (anomalias), ou os valores estão anormalmente "
        "concentrados; vale investigar os casos extremos."
    ),
    "muitos_zeros": (
        "boa parte dos valores é zero, o que pode indicar campo não preenchido na "
        "maioria dos registros, ou que zero é um valor legítimo e frequente nesse contexto."
    ),
    "muitos_negativos": (
        "boa parte dos valores é negativa; vale confirmar se isso faz sentido pra essa "
        "coluna (estorno, ajuste) ou se indica erro de lançamento."
    ),
    "desequilibrio_categorico": (
        "poucas categorias concentram quase todos os registros; pode refletir a realidade "
        "do negócio ou indicar que valores raros não estão sendo registrados."
    ),
    "tipo_fisico_divergente": (
        "a coluna está declarada como texto no banco de origem, mas a maioria dos valores "
        "é interpretável como número ou data; pode ser uma modelagem de tipo inadequada, ou "
        "um identificador mantido como texto de propósito (ex.: CPF/CNPJ)."
    ),
    "dependencia_funcional_com_excecoes": (
        "uma coluna quase sempre determina a outra, mas algumas linhas quebram essa regra; "
        "pode ser exceção legítima de negócio ou erro de cadastro nessas linhas."
    ),
}
_LEGENDA_ALERTA_DESCONHECIDA = "alerta automático do sistema (sem descrição cadastrada pra esse código)."


def _badge_classificacao(classificacao: Optional[str]) -> str:
    if not classificacao:
        return ""
    cor_texto, cor_fundo = CORES_CLASSIFICACAO.get(classificacao, ("#333", "#eee"))
    return (
        f'<span style="background:{cor_fundo};color:{cor_texto};padding:3px 12px;'
        f'border-radius:12px;font-weight:600;font-size:0.9em;">{html.escape(classificacao)}</span>'
    )


def _fmt(valor: Any, sufixo: str = "", casas: int = 2) -> str:
    if valor is None:
        return "—"
    if isinstance(valor, (int, float)):
        return f"{valor:.{casas}f}{sufixo}"
    return html.escape(str(valor))


def _fmt_tipo_coluna(tipo_dado_inferido: Optional[str]) -> str:
    """'Unsupported' é o rótulo interno do profiler (ver duckdb_profiler.py) pra
    coluna sem nenhum valor não-nulo pra inferir tipo algum; no relatório isso vira
    um rótulo que qualquer leitor entende de cara."""
    if tipo_dado_inferido == "Unsupported":
        return "Coluna vazia"
    return html.escape(tipo_dado_inferido) if tipo_dado_inferido else "?"


def _fmt_variacao(valor: Optional[float]) -> str:
    if valor is None:
        return "<span style=\"color:#6b7280\">sem execução anterior</span>"
    cor = "#3ddc84" if valor >= 0 else "#ff6b5e"
    seta = "▲" if valor >= 0 else "▼"
    return f'<span style="color:{cor};font-weight:600">{seta} {abs(valor):.2f} pts</span>'


# ------------------------------------------------------------------ #
# Acesso a dados (Postgres: mesmas tabelas que o loader.py escreve)
# ------------------------------------------------------------------ #

def _buscar_execucao_base(engine: Engine, nome_base: str, sk_execucao: Optional[int] = None) -> Optional[Dict[str, Any]]:
    with engine.begin() as conn:
        if sk_execucao is not None:
            filtro_execucao = "AND fb.sk_execucao = :sk_execucao"
        else:
            filtro_execucao = ""
        row = conn.execute(
            text(
                f"""
                SELECT fb.sk_execucao, b.sk_base, b.nome_base, b.catalogo, b.schema_origem,
                       ex.data_hora_execucao, ex.ferramenta, ex.modo_coleta, ex.duracao_segundos,
                       fb.qtd_linhas, fb.qtd_colunas, fb.percentual_celulas_nulas,
                       fb.qtd_colunas_com_nulo, fb.qtd_linhas_duplicadas, fb.percentual_linhas_duplicadas,
                       fb.score_final_base, fb.classificacao_final_base,
                       fb.score_final_execucao_anterior, fb.variacao_score_final,
                       fb.dias_desde_execucao_anterior, fb.qtd_execucoes_anteriores
                FROM fato_perfilamento_base fb
                JOIN dim_base b ON b.sk_base = fb.sk_base
                JOIN dim_execucao ex ON ex.sk_execucao = fb.sk_execucao
                WHERE b.nome_base = :nome_base {filtro_execucao}
                ORDER BY ex.data_hora_execucao DESC
                LIMIT 1
                """
            ),
            {"nome_base": nome_base, "sk_execucao": sk_execucao},
        ).mappings().fetchone()
    return dict(row) if row else None


def _buscar_colunas(engine: Engine, sk_execucao: int) -> List[Dict[str, Any]]:
    with engine.begin() as conn:
        rows = conn.execute(
            text(
                """
                SELECT a.nome_coluna, a.posicao_coluna, f.tipo_dado_inferido,
                       f.percentual_valores_nulos, f.percentual_valores_distintos,
                       f.score_completude, f.score_unicidade, f.score_consistencia,
                       f.score_acuracia, f.score_atualidade, f.score_conformidade_regras,
                       f.score_geral, f.classificacao, f.variacao_score_geral
                FROM fato_perfilamento_coluna f
                JOIN dim_atributo a ON a.sk_atributo = f.sk_atributo
                WHERE f.sk_execucao = :sk_execucao
                ORDER BY f.score_geral ASC, a.posicao_coluna ASC
                """
            ),
            {"sk_execucao": sk_execucao},
        ).mappings().fetchall()
    return [dict(r) for r in rows]


def _buscar_regras(engine: Engine, sk_execucao: int) -> List[Dict[str, Any]]:
    with engine.begin() as conn:
        rows = conn.execute(
            text(
                """
                SELECT r.codigo, r.nome_exibicao, ra.origem, ra.colunas_envolvidas,
                       ra.passou, ra.percentual_conformidade, ra.qtd_violacoes, ra.qtd_linhas_avaliadas,
                       ra.mensagem, ra.parametros
                FROM fato_regra_aplicada ra
                JOIN dim_regra r ON r.sk_regra_tipo = ra.sk_regra_tipo
                WHERE ra.sk_execucao = :sk_execucao
                ORDER BY ra.passou ASC, ra.origem, r.nome_exibicao
                """
            ),
            {"sk_execucao": sk_execucao},
        ).mappings().fetchall()
    return [dict(r) for r in rows]


def _buscar_matriz_correlacoes(engine: Engine, sk_execucao: int) -> List[Dict[str, Any]]:
    with engine.begin() as conn:
        rows = conn.execute(
            text(
                """
                SELECT coluna_a, coluna_b, valor_correlacao
                FROM fato_correlacao
                WHERE sk_execucao = :sk_execucao
                """
            ),
            {"sk_execucao": sk_execucao},
        ).mappings().fetchall()
    return [dict(r) for r in rows]


def _buscar_dependencias_funcionais(engine: Engine, sk_execucao: int) -> List[Dict[str, Any]]:
    with engine.begin() as conn:
        rows = conn.execute(
            text(
                """
                SELECT coluna_origem, coluna_destino, qtd_grupos_origem,
                       percentual_grupos_sem_excecao, qtd_linhas_excecao, qtd_linhas_avaliadas
                FROM fato_dependencia_funcional
                WHERE sk_execucao = :sk_execucao
                ORDER BY percentual_grupos_sem_excecao DESC, qtd_grupos_origem DESC
                """
            ),
            {"sk_execucao": sk_execucao},
        ).mappings().fetchall()
    return [dict(r) for r in rows]


def _buscar_padrao_ausencia_alto(engine: Engine, sk_execucao: int, limiar: float = 0.7) -> List[Dict[str, Any]]:
    with engine.begin() as conn:
        rows = conn.execute(
            text(
                """
                SELECT coluna_a, coluna_b, correlacao_nulidade
                FROM fato_padrao_ausencia
                WHERE sk_execucao = :sk_execucao AND ABS(correlacao_nulidade) >= :limiar
                ORDER BY ABS(correlacao_nulidade) DESC
                LIMIT 30
                """
            ),
            {"sk_execucao": sk_execucao, "limiar": limiar},
        ).mappings().fetchall()
    return [dict(r) for r in rows]


def _buscar_duplicatas_amostra(engine: Engine, sk_execucao: int, limite: int = 5) -> List[Dict[str, Any]]:
    with engine.begin() as conn:
        rows = conn.execute(
            text("SELECT linha_duplicada FROM fato_duplicatas WHERE sk_execucao = :sk_execucao LIMIT :limite"),
            {"sk_execucao": sk_execucao, "limite": limite},
        ).fetchall()
    return [r[0] for r in rows]


# ------------------------------------------------------------------ #
# Construção do HTML
# ------------------------------------------------------------------ #

_CSS_BASE = """
:root { color-scheme: dark; }
body { font-family: -apple-system, "Segoe UI", Roboto, Arial, sans-serif; color: #e7e9ee; background: #0f1115;
       margin: 0; padding: 40px 24px; }
.container { max-width: 1100px; margin: 0 auto; }
h1 { font-size: 1.6em; margin-bottom: 4px; color: #f5f6f8; }
h2 { font-size: 1.2em; margin-top: 36px; border-bottom: 2px solid #262a33; padding-bottom: 6px; color: #f5f6f8; }
.subtitulo { color: #9aa0ab; font-size: 0.95em; margin-bottom: 24px; }
.cartao-score { display: flex; align-items: center; gap: 24px; background: #171a21; border: 1px solid #262a33;
                border-radius: 12px; padding: 24px; box-shadow: 0 1px 3px rgba(0,0,0,0.3); margin-bottom: 24px; }
.score-numero { font-size: 2.8em; font-weight: 700; }
.grid-resumo { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 12px; margin: 16px 0; }
.item-resumo { background: #171a21; border: 1px solid #262a33; border-radius: 8px; padding: 14px 16px; }
.item-resumo .rotulo { font-size: 0.8em; color: #9aa0ab; }
.item-resumo .valor { font-size: 1.3em; font-weight: 600; color: #f5f6f8; }
table { width: 100%; border-collapse: collapse; background: #171a21; border: 1px solid #262a33; border-radius: 8px;
        overflow: hidden; font-size: 0.9em; }
th, td { padding: 8px 12px; text-align: left; border-bottom: 1px solid #262a33; color: #d7dae0; }
th { background: #1d2029; font-weight: 600; color: #aeb4c0; }
tr:last-child td { border-bottom: none; }
tr:hover td { background: #1b1e26; }
.lista-problemas { list-style: none; padding: 0; }
.lista-problemas li { background: #171a21; border: 1px solid #262a33; border-radius: 8px; padding: 12px 16px;
                      margin-bottom: 8px; color: #d7dae0; }
.falhou { border-left: 4px solid #e5484d; }
.passou { border-left: 4px solid #2dd4a7; }
.rodape { margin-top: 40px; color: #6b7280; font-size: 0.8em; text-align: center; }
.tag-origem { font-size: 0.75em; padding: 1px 8px; border-radius: 10px; background: #262a33; color: #aeb4c0; }
table.heatmap { table-layout: auto; width: auto; }
table.heatmap th, table.heatmap td { padding: 4px 6px; font-size: 0.78em; white-space: nowrap; min-width: 48px; }
table.heatmap th:first-child { text-align: right; background: #1d2029; }
code { background: #1d2029; padding: 1px 6px; border-radius: 4px; color: #d7dae0; }
table.alertas-pivot td { text-align: center; font-variant-numeric: tabular-nums; }
table.alertas-pivot td:first-child { text-align: left; font-weight: 600; color: #e7e9ee; }
table.alertas-pivot td.valor-alerta { color: #ffb454; font-weight: 600; }
table.alertas-pivot td.vazio { color: #3d424d; }
.legenda-alertas { list-style: none; padding: 0; margin-top: 12px; }
.legenda-alertas li { padding: 8px 0; border-bottom: 1px solid #1d2029; color: #aeb4c0; font-size: 0.88em; }
.legenda-alertas li:last-child { border-bottom: none; }
.legenda-alertas strong { color: #e7e9ee; }
.legenda-alertas em { color: #7d8390; font-style: normal; }
"""


def _cabecalho(execucao: Dict[str, Any], titulo_pagina: str) -> str:
    dt = execucao["data_hora_execucao"]
    dt_str = dt.strftime("%d/%m/%Y às %H:%M") if isinstance(dt, datetime) else str(dt)
    return f"""
<div class="container">
<h1>{html.escape(titulo_pagina)}</h1>
<div class="subtitulo">
    Base: <strong>{html.escape(execucao['nome_base'])}</strong>
    ({html.escape(execucao['catalogo'] or '')}.{html.escape(execucao['schema_origem'] or '')})
    &middot; Perfilada em {dt_str} via <strong>{html.escape(execucao['ferramenta'])}</strong>
    &middot; coleta {html.escape(execucao['modo_coleta'])}
</div>
"""


def _cartao_score(execucao: Dict[str, Any]) -> str:
    classificacao = execucao["classificacao_final_base"]
    cor_texto, _ = CORES_CLASSIFICACAO.get(classificacao, ("#333", "#eee"))
    return f"""
<div class="cartao-score">
    <div class="score-numero" style="color:{cor_texto}">{_fmt(execucao['score_final_base'], casas=1)}</div>
    <div>
        <div>{_badge_classificacao(classificacao)}</div>
        <div style="margin-top:6px;color:#666">
            Variação desde a execução anterior: {_fmt_variacao(execucao.get('variacao_score_final'))}
        </div>
    </div>
</div>
"""


def _grid_resumo(execucao: Dict[str, Any]) -> str:
    itens = [
        ("Linhas", f"{execucao['qtd_linhas']:,}".replace(",", ".")),
        ("Colunas", str(execucao["qtd_colunas"])),
        ("% células nulas", _fmt(execucao["percentual_celulas_nulas"], "%")),
        ("Colunas com nulo", str(execucao["qtd_colunas_com_nulo"])),
        ("% linhas duplicadas", _fmt(execucao["percentual_linhas_duplicadas"], "%")),
        ("Duração do profiling", f"{execucao['duracao_segundos']:.1f}s" if execucao.get("duracao_segundos") else "—"),
    ]
    células = "".join(
        f'<div class="item-resumo"><div class="rotulo">{html.escape(rotulo)}</div>'
        f'<div class="valor">{valor}</div></div>'
        for rotulo, valor in itens
    )
    return f'<div class="grid-resumo">{células}</div>'


def _piores_colunas(colunas: List[Dict[str, Any]], n: int = 5) -> str:
    piores = [c for c in colunas if c["score_geral"] is not None][:n]
    if not piores:
        return "<p>Nenhuma coluna com problema relevante.</p>"
    linhas = "".join(
        f"<li>"
        f"<strong>{html.escape(c['nome_coluna'])}</strong> ({_fmt_tipo_coluna(c['tipo_dado_inferido'])}): "
        f"score {_fmt(c['score_geral'], casas=1)} {_badge_classificacao(c['classificacao'])}"
        f"</li>"
        for c in piores
    )
    return f'<ul class="lista-problemas">{linhas}</ul>'


def _valor_celula_alerta(r: Dict[str, Any]) -> str:
    """Extrai, de `parametros` (fato_regra_aplicada), um valor curto e representativo
    pra mostrar entre parênteses na tabela-pivô de alertas automáticos do sistema.
    Código não reconhecido (alerta novo, ainda sem mapeamento aqui) cai no % de
    conformidade, campo comum a toda regra."""
    codigo = r.get("codigo")
    params = r.get("parametros") or {}

    if codigo == "cardinalidade_muito_alta":
        return _fmt(params.get("percentual_distintos"), "%")
    if codigo == "correlacao_alta":
        valor = params.get("valor_correlacao")
        return f"{valor:.2f}" if valor is not None else "—"
    if codigo == "distorcao_estatistica":
        valor = params.get("assimetria")
        return f"assimetria {valor:.2f}" if valor is not None else "—"
    if codigo == "curtose_extrema":
        valor = params.get("curtose")
        return f"curtose {valor:.2f}" if valor is not None else "—"
    if codigo == "muitos_zeros":
        return _fmt(params.get("percentual_zeros"), "%")
    if codigo == "muitos_negativos":
        return _fmt(params.get("percentual_negativos"), "%")
    if codigo == "desequilibrio_categorico":
        valor = params.get("indice_concentracao")
        return f"{valor:.2f}" if valor is not None else "—"
    if codigo == "tipo_fisico_divergente":
        return _fmt(params.get("percentual_parseavel"), "%")
    if codigo == "dependencia_funcional_com_excecoes":
        pct_sem_excecao = params.get("percentual_grupos_sem_excecao")
        qtd_excecao = params.get("qtd_linhas_excecao")
        if pct_sem_excecao is not None and qtd_excecao is not None:
            rotulo_excecao = "exceção" if qtd_excecao == 1 else "exceções"
            return f"{pct_sem_excecao:.1f}%, {qtd_excecao} {rotulo_excecao}"
        return "—"
    return _fmt(r.get("percentual_conformidade"), "%")


def _tabela_pivot_alertas(regras_sistema: List[Dict[str, Any]]) -> str:
    """Tabela-pivô: uma coluna por tipo de alerta automático do sistema, uma linha por
    coluna (ou par de colunas) do dataset que o disparou, valor entre parênteses na
    célula. Substitui a antiga lista encadeada de alertas, que repetia o nome do
    alerta a cada item. Só recebe regras origem='sistema': regras de negócio
    configuradas no Streamlit (origem='usuario') são renderizadas à parte, no
    formato antigo, por quem chama esta função."""
    falhas = [r for r in regras_sistema if not r["passou"]]
    if not falhas:
        return "<p>Nenhum alerta do sistema nessa execução.</p>"

    colunas_alerta: List[str] = []
    linhas_chave: List[str] = []
    pivot: Dict[str, Dict[str, str]] = {}
    codigo_do_alerta: Dict[str, Optional[str]] = {}

    for r in falhas:
        nome_alerta = r["nome_exibicao"]
        linha = r["colunas_envolvidas"] or "—"
        if nome_alerta not in colunas_alerta:
            colunas_alerta.append(nome_alerta)
        if linha not in linhas_chave:
            linhas_chave.append(linha)
        pivot.setdefault(linha, {})[nome_alerta] = _valor_celula_alerta(r)
        codigo_do_alerta[nome_alerta] = r.get("codigo")

    linhas_chave.sort()

    cabecalho = "<th>Coluna(s)</th>" + "".join(f"<th>{html.escape(c)}</th>" for c in colunas_alerta)
    corpo = "".join(
        "<tr>"
        f"<td>{html.escape(linha)}</td>"
        + "".join(
            (
                f'<td class="valor-alerta">({html.escape(pivot[linha][col])})</td>'
                if col in pivot.get(linha, {})
                else '<td class="vazio">—</td>'
            )
            for col in colunas_alerta
        )
        + "</tr>"
        for linha in linhas_chave
    )
    tabela = f'<table class="alertas-pivot"><tr>{cabecalho}</tr>{corpo}</table>'

    def _item_legenda(nome_alerta: str) -> str:
        texto = _LEGENDA_ALERTAS_SISTEMA.get(codigo_do_alerta.get(nome_alerta), _LEGENDA_ALERTA_DESCONHECIDA)
        linhas_do_alerta = [linha for linha in linhas_chave if nome_alerta in pivot.get(linha, {})]
        encontrada_em = ", ".join(html.escape(linha) for linha in linhas_do_alerta)
        return (
            f"<li><strong>{html.escape(nome_alerta)}</strong>: {html.escape(texto)} "
            f"<em><strong>Encontrada em:</strong> {encontrada_em}.</em></li>"
        )

    itens_legenda = "".join(_item_legenda(nome_alerta) for nome_alerta in colunas_alerta)
    legenda = f'<ul class="legenda-alertas">{itens_legenda}</ul>'

    return f"{tabela}{legenda}"


def _secao_regras_usuario_executivo(regras_usuario: List[Dict[str, Any]]) -> str:
    """Regras de negócio configuradas pelo usuário via Streamlit (origem='usuario'):
    mantém o formato antigo (lista, só falhas), já que a tabela-pivô é exclusiva dos
    alertas automáticos do sistema. Omite a seção inteira se a base não tem nenhuma
    regra de usuário configurada."""
    if not regras_usuario:
        return ""

    falhas = [r for r in regras_usuario if not r["passou"]]
    if not falhas:
        corpo = "<p>Nenhuma regra de negócio violada nessa execução.</p>"
    else:
        def _linha(r):
            evidencia, conclusao = _separar_evidencia_conclusao(r["mensagem"])
            texto = f"{evidencia} {conclusao}".strip() if conclusao else evidencia
            return (
                f'<li class="falhou">'
                f'<span class="tag-origem">regra do usuário</span> '
                f"<strong>{html.escape(r['nome_exibicao'])}</strong> "
                f"({html.escape(r['colunas_envolvidas'] or '')}): {html.escape(texto)}"
                f"</li>"
            )

        corpo = f'<ul class="lista-problemas">{"".join(_linha(r) for r in falhas)}</ul>'

    return f"<h2>Regras de negócio</h2>{corpo}"


def _tabela_regras_usuario_detalhado(regras_usuario: List[Dict[str, Any]]) -> str:
    """Mesma ideia da função acima, mas no formato antigo do relatório detalhado:
    tabela completa (passou e não passou), uma linha por regra, com evidência
    técnica. Omite a seção se não há regra de usuário.

    Sem coluna de "possível conclusão": regra de usuário nunca usa o separador
    evidência/conclusão (ver _separar_evidencia_conclusao), então essa coluna
    sempre saía vazia aqui."""
    if not regras_usuario:
        return ""

    cabecalho = (
        "<tr><th>Regra</th><th>Colunas</th><th>Resultado</th>"
        "<th>% conformidade</th><th>Violações</th><th>Evidência técnica</th></tr>"
    )

    def _fmt_violacoes(r):
        if r["qtd_violacoes"] is None:
            return "—"
        if r.get("qtd_linhas_avaliadas"):
            return f"{r['qtd_violacoes']}/{r['qtd_linhas_avaliadas']}"
        return str(r["qtd_violacoes"])

    def _linha(r):
        return (
            "<tr>"
            f"<td>{html.escape(r['nome_exibicao'])}</td>"
            f"<td>{html.escape(r['colunas_envolvidas'] or '')}</td>"
            f"<td>{'✅' if r['passou'] else '❌'}</td>"
            f"<td>{_fmt(r['percentual_conformidade'], '%', casas=2)}</td>"
            f"<td>{_fmt_violacoes(r)}</td>"
            f"<td>{html.escape(r['mensagem'] or '')}</td>"
            "</tr>"
        )

    linhas = "".join(_linha(r) for r in regras_usuario)
    return f"<h2>Regras de negócio</h2><table>{cabecalho}{linhas}</table>"


def _tabela_colunas_completa(colunas: List[Dict[str, Any]]) -> str:
    cabecalho = (
        "<tr><th>Coluna</th><th>Tipo</th><th>% nulos</th><th>% distintos</th>"
        "<th>Completude</th><th>Unicidade</th><th>Consistência</th><th>Acurácia</th>"
        "<th>Atualidade</th><th>Regras</th><th>Score geral</th><th>Classificação</th></tr>"
    )
    linhas = "".join(
        "<tr>"
        f"<td>{html.escape(c['nome_coluna'])}</td>"
        f"<td>{_fmt_tipo_coluna(c['tipo_dado_inferido'])}</td>"
        f"<td>{_fmt(c['percentual_valores_nulos'], '%')}</td>"
        f"<td>{_fmt(c['percentual_valores_distintos'], '%')}</td>"
        f"<td>{_fmt(c['score_completude'])}</td>"
        f"<td>{_fmt(c['score_unicidade'])}</td>"
        f"<td>{_fmt(c['score_consistencia'])}</td>"
        f"<td>{_fmt(c['score_acuracia'])}</td>"
        f"<td>{_fmt(c['score_atualidade'])}</td>"
        f"<td>{_fmt(c['score_conformidade_regras'])}</td>"
        f"<td><strong>{_fmt(c['score_geral'], casas=1)}</strong></td>"
        f"<td>{_badge_classificacao(c['classificacao'])}</td>"
        "</tr>"
        for c in colunas
    )
    return f"<table>{cabecalho}{linhas}</table>"


def _cor_heatmap(valor: Optional[float]) -> str:
    if valor is None:
        return "#f3f3f3"
    intensidade = min(abs(valor), 1.0)
    if valor >= 0:
        r, g, b = 255, int(255 - 140 * intensidade), int(255 - 220 * intensidade)
    else:
        r, g, b = int(255 - 200 * intensidade), int(255 - 90 * intensidade), 255
    return f"rgb({r},{g},{b})"


def _heatmap_correlacoes(pares: List[Dict[str, Any]]) -> str:
    if not pares:
        return "<p>Nenhum par de colunas elegível para matriz de correlação nessa execução.</p>"

    colunas = sorted({p["coluna_a"] for p in pares} | {p["coluna_b"] for p in pares})
    valores = {(p["coluna_a"], p["coluna_b"]): p["valor_correlacao"] for p in pares}

    def _valor(a: str, b: str) -> Optional[float]:
        if a == b:
            return 1.0
        return valores.get((a, b), valores.get((b, a)))

    cabecalho = "<th></th>" + "".join(f"<th>{html.escape(c)}</th>" for c in colunas)
    linhas = "".join(
        f"<tr><th>{html.escape(a)}</th>"
        + "".join(
            f'<td style="background:{_cor_heatmap(_valor(a, b))};color:#1a1a1a;text-align:center">{_fmt(_valor(a, b), casas=2)}</td>'
            for b in colunas
        )
        + "</tr>"
        for a in colunas
    )
    return f'<div style="overflow-x:auto"><table class="heatmap"><tr>{cabecalho}</tr>{linhas}</table></div>'


def _tabela_dependencias_funcionais(achados: List[Dict[str, Any]]) -> str:
    if not achados:
        return "<p>Nenhuma dependência funcional encontrada entre colunas.</p>"
    cabecalho = (
        "<tr><th>Origem → Destino</th><th>Grupos na origem</th>"
        "<th>% grupos sem exceção</th><th>Linhas de exceção</th><th>Linhas avaliadas</th></tr>"
    )
    linhas = "".join(
        "<tr>"
        f"<td>{html.escape(a['coluna_origem'])} → {html.escape(a['coluna_destino'])}</td>"
        f"<td>{a['qtd_grupos_origem']}</td>"
        f"<td>{_fmt(a['percentual_grupos_sem_excecao'], '%')}</td>"
        f"<td>{a['qtd_linhas_excecao']}</td>"
        f"<td>{a['qtd_linhas_avaliadas']}</td>"
        "</tr>"
        for a in achados
    )
    return f"<table>{cabecalho}{linhas}</table>"


def _tabela_padrao_ausencia(pares: List[Dict[str, Any]]) -> str:
    if not pares:
        return "<p>Nenhum par de colunas com nulos fortemente correlacionados (≥0,70) encontrado.</p>"
    cabecalho = "<tr><th>Coluna A</th><th>Coluna B</th><th>Correlação de nulidade</th></tr>"
    linhas = "".join(
        "<tr>"
        f"<td>{html.escape(p['coluna_a'])}</td><td>{html.escape(p['coluna_b'])}</td>"
        f"<td>{_fmt(p['correlacao_nulidade'], casas=3)}</td>"
        "</tr>"
        for p in pares
    )
    return f"<table>{cabecalho}{linhas}</table>"


def _rodape() -> str:
    agora = datetime.now().strftime("%d/%m/%Y %H:%M")
    return f'<div class="rodape">Relatório gerado automaticamente pelo dqp em {agora}.</div></div>'


def gerar_html_executivo(engine: Engine, nome_base: str, sk_execucao: Optional[int] = None) -> str:
    execucao = _buscar_execucao_base(engine, nome_base, sk_execucao)
    if execucao is None:
        raise ValueError(f"Nenhuma execução encontrada para a base '{nome_base}'")

    colunas = _buscar_colunas(engine, execucao["sk_execucao"])
    regras = _buscar_regras(engine, execucao["sk_execucao"])
    regras_sistema = [r for r in regras if r["origem"] == "sistema"]
    regras_usuario = [r for r in regras if r["origem"] != "sistema"]

    corpo = f"""<!doctype html><html lang="pt-br"><head><meta charset="utf-8">
<meta name="color-scheme" content="dark">
<title>Resumo de qualidade: {html.escape(nome_base)}</title><style>{_CSS_BASE}</style></head><body>
{_cabecalho(execucao, "Resumo de Qualidade de Dados")}
{_cartao_score(execucao)}
{_grid_resumo(execucao)}
<h2>Colunas que mais precisam de atenção</h2>
{_piores_colunas(colunas)}
<h2>Alertas do sistema</h2>
{_tabela_pivot_alertas(regras_sistema)}
{_secao_regras_usuario_executivo(regras_usuario)}
{_rodape()}
</body></html>"""
    return corpo


def gerar_html_detalhado(engine: Engine, nome_base: str, sk_execucao: Optional[int] = None) -> str:
    execucao = _buscar_execucao_base(engine, nome_base, sk_execucao)
    if execucao is None:
        raise ValueError(f"Nenhuma execução encontrada para a base '{nome_base}'")

    sk_execucao_real = execucao["sk_execucao"]
    colunas = _buscar_colunas(engine, sk_execucao_real)
    regras = _buscar_regras(engine, sk_execucao_real)
    regras_sistema = [r for r in regras if r["origem"] == "sistema"]
    regras_usuario = [r for r in regras if r["origem"] != "sistema"]
    matriz_correlacoes = _buscar_matriz_correlacoes(engine, sk_execucao_real)
    dependencias_funcionais = _buscar_dependencias_funcionais(engine, sk_execucao_real)
    padrao_ausencia_alto = _buscar_padrao_ausencia_alto(engine, sk_execucao_real)
    duplicatas = _buscar_duplicatas_amostra(engine, sk_execucao_real)

    bloco_duplicatas = ""
    if duplicatas:
        exemplos = "".join(f"<li><code>{html.escape(str(d))}</code></li>" for d in duplicatas)
        bloco_duplicatas = f"<h2>Amostra de linhas duplicadas</h2><ul>{exemplos}</ul>"

    corpo = f"""<!doctype html><html lang="pt-br"><head><meta charset="utf-8">
<meta name="color-scheme" content="dark">
<title>Relatório detalhado: {html.escape(nome_base)}</title><style>{_CSS_BASE}</style></head><body>
{_cabecalho(execucao, "Relatório Detalhado de Qualidade de Dados")}
{_cartao_score(execucao)}
{_grid_resumo(execucao)}
<h2>Todas as colunas</h2>
{_tabela_colunas_completa(colunas)}
<h2>Alertas do sistema</h2>
{_tabela_pivot_alertas(regras_sistema)}
{_tabela_regras_usuario_detalhado(regras_usuario)}
<h2>Matriz de correlação entre colunas</h2>
{_heatmap_correlacoes(matriz_correlacoes)}
<h2>Dependências funcionais encontradas</h2>
{_tabela_dependencias_funcionais(dependencias_funcionais)}
<h2>Padrão de ausência: colunas com nulos correlacionados (≥0,70)</h2>
{_tabela_padrao_ausencia(padrao_ausencia_alto)}
{bloco_duplicatas}
{_rodape()}
</body></html>"""
    return corpo
