use polars::prelude::*;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::conciliacao::{Grupo, grupos_conciliados};
use super::munkres::{EscalaMunkres, para_centavos};
use crate::{
    CFOP_DE_ARMAZENAGEM, CFOP_DE_INDUSTRIALIZACAO, Desempate, EnquadramentoAliquota, JoinError,
    JoinResult,
    Side::{Left, Right},
    classificar_aliquotas_do_item, coluna, munkres_assignments,
    regime_fiscal::{legislacao_aliquota_zero::base_legal_de_aliquota_zero, parse_ncm_to_u64},
};

/// Colunas do DataFrame agrupado por chave com as listas de valores dos itens.
pub(crate) const VALORES_EFD: &str = "Valores dos Itens da Nota Fiscal EFD";
pub(crate) const VALORES_NFE: &str = "Valores dos Itens da Nota Fiscal NFE";
/// Coluna temporária com a observação informativa sobre o pareamento de cada linha.
pub(crate) const NOTA_DO_PAREAMENTO: &str = "Nota do Pareamento";
/// Colunas temporárias propagadas apenas para linhas repartidas dentro de grupo homogêneo
/// 100% Alíquota Zero (evita duplicar valores monetários da NF-e na aba de itens).
pub(crate) const GRUPO_BASE_ZERO: &str = "Grupo Alíquota Zero Base Legal";
pub(crate) const GRUPO_ZERO_LC224: &str = "Grupo Alíquota Zero LC224";

/// Enquadramento de um item da NF-e para fins da glosa automática da Situação 03.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum EnquadramentoItemNfe {
    AliquotaZeroSemValor,
    AliquotaZeroLc224,
    Outro,
}

/// Uma linha da EFD, o item seguro do documento que lhe coube (ou `None` se inseguro/sem par)
/// e as colunas auxiliares para repartição homogênea.
#[derive(Debug, PartialEq)]
struct Par {
    efd: u64,
    nfe: Option<u64>,
    nota: Option<String>,
    grupo_base_zero: Option<&'static str>,
    grupo_zero_lc224: Option<bool>,
}

/// Itens de um documento fiscal nas duas origens.
struct Documento {
    chave: String,
    linhas_efd: Vec<u64>,
    linhas_nfe: Vec<u64>,
    valores_efd: Vec<f64>,
    valores_nfe: Vec<f64>,
    ncms_efd: Vec<Option<String>>,
    ncms_nfe: Vec<Option<String>>,
    descricoes_efd: Vec<Option<String>>,
    descricoes_nfe: Vec<Option<String>>,
    aliq_pis_nfe: Vec<Option<f64>>,
    aliq_cof_nfe: Vec<Option<f64>>,
    origens_nfe: Vec<Option<String>>,
    regimes_nfe: Vec<Option<i16>>,
    cfops_nfe: Vec<Option<i64>>,
}

/// Remove acentos comuns da língua portuguesa para comparação robusta entre ERP e XML.
#[inline]
fn sem_acento(c: char) -> char {
    match c {
        'á' | 'à' | 'â' | 'ã' | 'ä' | 'Á' | 'À' | 'Â' | 'Ã' | 'Ä' => 'A',
        'é' | 'è' | 'ê' | 'ë' | 'É' | 'È' | 'Ê' | 'Ë' => 'E',
        'í' | 'ì' | 'î' | 'ï' | 'Í' | 'Ì' | 'Î' | 'Ï' => 'I',
        'ó' | 'ò' | 'ô' | 'õ' | 'ö' | 'Ó' | 'Ò' | 'Ô' | 'Õ' | 'Ö' => 'O',
        'ú' | 'ù' | 'û' | 'ü' | 'Ú' | 'Ù' | 'Û' | 'Ü' => 'U',
        'ç' | 'Ç' => 'C',
        'ñ' | 'Ñ' => 'N',
        _ => c.to_ascii_uppercase(),
    }
}

/// Normaliza uma descrição: remove acentos/pontuação, converte para caixa alta e colapsa espaços.
fn normalizar_texto(texto: &str) -> Option<String> {
    let mut limpo = String::with_capacity(texto.len());
    let mut espaco = true;
    for ch in texto.chars().map(sem_acento) {
        if ch.is_ascii_alphanumeric() {
            limpo.push(ch);
            espaco = false;
        } else if !espaco {
            limpo.push(' ');
            espaco = true;
        }
    }
    let norm = limpo.trim_end().to_string();
    (!norm.is_empty()).then_some(norm)
}

/// Verifica se duas descrições normalizadas representam o mesmo item,
/// tolerando truncamento de prefixo na EFD a partir de 8 caracteres.
#[inline]
fn descricoes_compativeis(a: Option<&str>, b: Option<&str>) -> bool {
    match (a, b) {
        (Some(da), Some(db)) => {
            da == db
                || (da.len() >= 8 && db.starts_with(da))
                || (db.len() >= 8 && da.starts_with(db))
        }
        _ => false,
    }
}

#[inline]
fn eh_cfop_de_insumo(cfop: i64) -> bool {
    i32::try_from(cfop)
        .is_ok_and(|c| CFOP_DE_ARMAZENAGEM.contains(&c) || CFOP_DE_INDUSTRIALIZACAO.contains(&c))
}

impl Documento {
    /// Critérios de desempate entre o item `i` da EFD e o item `j` da NF-e (`NCM > Descrição`).
    #[inline]
    fn desempate(&self, i: usize, j: usize) -> Desempate {
        let ncm = &self.ncms_efd[i];
        Desempate {
            mesmo_ncm: ncm.is_some() && *ncm == self.ncms_nfe[j],
            mesma_descricao: descricoes_compativeis(
                self.descricoes_efd[i].as_deref(),
                self.descricoes_nfe[j].as_deref(),
            ),
        }
    }

    fn base_legal_zero_nfe(&self, j: usize) -> Option<&'static str> {
        let ncm = parse_ncm_to_u64(self.ncms_nfe[j].as_deref()?)?;
        let desc = self.descricoes_nfe[j].as_deref().unwrap_or("");
        base_legal_de_aliquota_zero(ncm, desc)
    }

    /// Classifica o item `j` da NF-e quanto à elegibilidade à Situação 03 (Alíquota Zero).
    fn enquadramento_nfe(&self, j: usize) -> EnquadramentoItemNfe {
        if self.base_legal_zero_nfe(j).is_none() {
            return EnquadramentoItemNfe::Outro;
        }
        match classificar_aliquotas_do_item(self.aliq_pis_nfe[j], self.aliq_cof_nfe[j]) {
            EnquadramentoAliquota::SemValor => EnquadramentoItemNfe::AliquotaZeroSemValor,
            EnquadramentoAliquota::ReduzidaLc224 => EnquadramentoItemNfe::AliquotaZeroLc224,
            EnquadramentoAliquota::Tributada => EnquadramentoItemNfe::Outro,
        }
    }

    /// Indica se o grupo da NF-e cumpre os requisitos documentais da Situação 03.
    fn grupo_elegivel_situacao03(&self, grupo: &Grupo) -> bool {
        grupo.nfe.iter().all(|&j| {
            let origem_ok = self.origens_nfe[j]
                .as_deref()
                .is_some_and(|o| o.to_ascii_lowercase().contains("nfe"));
            let regime_ok = !matches!(self.regimes_nfe[j], Some(1 | 4));
            let cfop_ok = self.cfops_nfe[j].is_none_or(|c| !eh_cfop_de_insumo(c));
            origem_ok && regime_ok && cfop_ok
        })
    }

    /// Pré-fixa em `O(n)` itens repetidos idênticos `(valor_c, NCM, descrição)` quando:
    /// - `1 <= cnt_efd <= cnt_nfe` (garante ausência de disputa entre réplicas da EFD);
    /// - todos os itens da NF-e no grupo possuem o mesmo `enquadramento_nfe`;
    /// - não há colisão de prefixo com outro item de mesmo `valor_c` fora do grupo.
    ///
    /// HashMaps dimensionados por `resto_*` para evitar rehash no caminho quente.
    fn pre_fixar_itens_identicos(
        &self,
        resto_efd: &mut Vec<usize>,
        resto_nfe: &mut Vec<usize>,
        efd_c: &[i128],
        nfe_c: &[i128],
    ) -> Vec<(usize, usize)> {
        type ChaveIdentica<'a> = (i128, &'a str, &'a str);

        // Buckets por valor puro (para detectar colisão de prefixo) e por
        // (valor, NCM, descrição) (para pré-fixar réplicas idênticas).
        let mut por_valor_efd: HashMap<i128, Vec<usize>> = HashMap::with_capacity(resto_efd.len());
        let mut buckets_efd: HashMap<ChaveIdentica<'_>, Vec<usize>> =
            HashMap::with_capacity(resto_efd.len());
        for &i in resto_efd.iter() {
            por_valor_efd.entry(efd_c[i]).or_default().push(i);
            if let (Some(ncm), Some(desc)) = (
                self.ncms_efd[i].as_deref(),
                self.descricoes_efd[i].as_deref(),
            ) {
                buckets_efd
                    .entry((efd_c[i], ncm, desc))
                    .or_default()
                    .push(i);
            }
        }

        let mut por_valor_nfe: HashMap<i128, Vec<usize>> = HashMap::with_capacity(resto_nfe.len());
        let mut buckets_nfe: HashMap<ChaveIdentica<'_>, Vec<usize>> =
            HashMap::with_capacity(resto_nfe.len());
        for &j in resto_nfe.iter() {
            por_valor_nfe.entry(nfe_c[j]).or_default().push(j);
            if let (Some(ncm), Some(desc)) = (
                self.ncms_nfe[j].as_deref(),
                self.descricoes_nfe[j].as_deref(),
            ) {
                buckets_nfe
                    .entry((nfe_c[j], ncm, desc))
                    .or_default()
                    .push(j);
            }
        }

        let mut fixos = Vec::with_capacity(resto_efd.len().min(resto_nfe.len()));
        let mut usados_efd = vec![false; self.linhas_efd.len()];
        let mut usados_nfe = vec![false; self.linhas_nfe.len()];

        for (chave @ (v_c, _ncm, desc), idxs_efd) in buckets_efd {
            let Some(idxs_nfe) = buckets_nfe.get(&chave) else {
                continue;
            };
            // Não há disputa entre réplicas da EFD se cnt_efd <= cnt_nfe.
            if idxs_efd.len() > idxs_nfe.len() {
                continue;
            }
            // Homogeneidade fiscal: todos os itens NF-e do bucket com o mesmo enquadramento.
            let primeiro_enq = self.enquadramento_nfe(idxs_nfe[0]);
            if idxs_nfe
                .iter()
                .any(|&j| self.enquadramento_nfe(j) != primeiro_enq)
            {
                continue;
            }

            // Colisão de prefixo: outro item de mesmo valor, descrição compatível, fora do bucket.
            let colisao_nfe = por_valor_nfe.get(&v_c).is_some_and(|lista| {
                lista.iter().any(|&j| {
                    let outra = self.descricoes_nfe[j].as_deref();
                    outra != Some(desc) && descricoes_compativeis(Some(desc), outra)
                })
            });
            let colisao_efd = por_valor_efd.get(&v_c).is_some_and(|lista| {
                lista.iter().any(|&i| {
                    let outra = self.descricoes_efd[i].as_deref();
                    outra != Some(desc) && descricoes_compativeis(Some(desc), outra)
                })
            });
            if colisao_nfe || colisao_efd {
                continue;
            }

            for (&i, &j) in idxs_efd.iter().zip(idxs_nfe.iter()) {
                usados_efd[i] = true;
                usados_nfe[j] = true;
                fixos.push((i, j));
            }
        }

        if !fixos.is_empty() {
            resto_efd.retain(|&i| !usados_efd[i]);
            resto_nfe.retain(|&j| !usados_nfe[j]);
        }
        fixos
    }

    /// Pareia as linhas do documento de forma automática e juridicamente segura:
    /// só sobrevivem vínculos seguros (`nfe: Some(...)`); grupos mistos e empates
    /// globais ambíguos são descartados na origem (`nfe: None`).
    ///
    /// Ordem de etapas:
    /// 1. Grupos conciliados por NCM+soma → Munkres restrito (ou descarte se misto).
    /// 2. Pré-fixação O(n) de réplicas idênticas (valor, NCM, descrição).
    /// 3. Munkres no residual + checagem de empate global entre regimes distintos.
    ///
    /// `pares` é reservado com `n_efd` (uma linha de saída por item EFD).
    fn parear(&self) -> JoinResult<Vec<Par>> {
        let n_efd = self.linhas_efd.len();
        let n_nfe = self.linhas_nfe.len();
        if n_efd != self.valores_efd.len()
            || n_efd != self.ncms_efd.len()
            || n_efd != self.descricoes_efd.len()
            || n_nfe != self.valores_nfe.len()
            || n_nfe != self.ncms_nfe.len()
            || n_nfe != self.descricoes_nfe.len()
            || n_nfe != self.aliq_pis_nfe.len()
            || n_nfe != self.aliq_cof_nfe.len()
            || n_nfe != self.origens_nfe.len()
            || n_nfe != self.regimes_nfe.len()
            || n_nfe != self.cfops_nfe.len()
        {
            return Err(self.erro("quantidades de linhas, valores e atributos diferentes"));
        }

        let efd_c: Vec<i128> = self
            .valores_efd
            .iter()
            .copied()
            .map(para_centavos)
            .collect::<JoinResult<_>>()
            .map_err(|erro| self.erro(&erro.to_string()))?;
        let nfe_c: Vec<i128> = self
            .valores_nfe
            .iter()
            .copied()
            .map(para_centavos)
            .collect::<JoinResult<_>>()
            .map_err(|erro| self.erro(&erro.to_string()))?;

        let grupos = grupos_conciliados(
            &self.valores_efd,
            &self.ncms_efd,
            &self.valores_nfe,
            &self.ncms_nfe,
        );

        // Uma saída por linha EFD: reserva evita realocações nas três etapas.
        let mut pares = Vec::with_capacity(n_efd);
        let mut resto_efd: Vec<usize> = (0..n_efd).collect();
        let mut resto_nfe: Vec<usize> = (0..n_nfe).collect();

        // --- Etapa 1: grupos conciliados (aglutinação / repartição por NCM) ---
        for grupo in &grupos {
            resto_efd.retain(|i| !grupo.efd.contains(i));
            resto_nfe.retain(|j| !grupo.nfe.contains(j));

            let primeiro = self.enquadramento_nfe(grupo.nfe[0]);
            let grupo_misto = grupo
                .nfe
                .iter()
                .any(|&j| self.enquadramento_nfe(j) != primeiro);
            let nota = self.nota(grupo, grupo_misto);

            if grupo_misto {
                // Grupo misto: nenhum vínculo arbitrário sobrevive (segurança jurídica).
                for &i in &grupo.efd {
                    pares.push(Par {
                        efd: self.linhas_efd[i],
                        nfe: None,
                        nota: Some(nota.clone()),
                        grupo_base_zero: None,
                        grupo_zero_lc224: None,
                    });
                }
                continue;
            }

            let escolhidos = self.parear_itens(&grupo.efd, &grupo.nfe)?;
            // Metadados de Alíquota Zero só para linhas repartidas (sem par 1-a-1).
            let (rep_base, rep_lc224) = if self.grupo_elegivel_situacao03(grupo) {
                match (primeiro, self.base_legal_zero_nfe(grupo.nfe[0])) {
                    (EnquadramentoItemNfe::AliquotaZeroSemValor, Some(b)) => (Some(b), Some(false)),
                    (EnquadramentoItemNfe::AliquotaZeroLc224, Some(b)) => (Some(b), Some(true)),
                    _ => (None, None),
                }
            } else {
                (None, None)
            };

            for &i in &grupo.efd {
                let item = escolhidos.iter().find(|par| par.0 == i);
                let sobra = if item.is_none() {
                    "; linha sem item próprio no documento"
                } else {
                    ""
                };
                pares.push(Par {
                    efd: self.linhas_efd[i],
                    nfe: item.map(|par| self.linhas_nfe[par.1]),
                    nota: Some(format!("{nota}{sobra}")),
                    grupo_base_zero: if item.is_none() { rep_base } else { None },
                    grupo_zero_lc224: if item.is_none() { rep_lc224 } else { None },
                });
            }
        }

        // --- Etapa 2: pré-fixação O(n) de réplicas idênticas ---
        for (i, j) in self.pre_fixar_itens_identicos(&mut resto_efd, &mut resto_nfe, &efd_c, &nfe_c)
        {
            pares.push(Par {
                efd: self.linhas_efd[i],
                nfe: Some(self.linhas_nfe[j]),
                nota: None,
                grupo_base_zero: None,
                grupo_zero_lc224: None,
            });
        }

        // --- Etapa 3: Munkres residual + descarte de empate global entre regimes ---
        let escolhidos_resto = self.parear_itens(&resto_efd, &resto_nfe)?;
        // dono_nfe[j] = i  (quem da EFD ficou com o item j da NF-e no ótimo atual)
        let dono_nfe: HashMap<usize, usize> =
            HashMap::from_iter(escolhidos_resto.iter().map(|&(i, j)| (j, i)));

        let folga_c = resto_efd
            .iter()
            .map(|&i| efd_c[i].abs())
            .chain(resto_nfe.iter().map(|&j| nfe_c[j].abs()))
            .fold(0i128, i128::max);
        let linhas = resto_efd.len().min(resto_nfe.len()).max(1);
        let escala = EscalaMunkres::new(linhas, folga_c);

        for (i, j) in escolhidos_resto {
            let enq_j = self.enquadramento_nfe(j);
            let peso_ij = escala.peso_total(efd_c[i], nfe_c[j], self.desempate(i, j));

            // Empate global entre regimes distintos: descarta o vínculo (nfe: None).
            // Dois cenários de ambiguidade:
            //   a) k livre e peso(i,k) == peso(i,j);
            //   b) k já atribuído a i_outro e a troca (i↔i_outro, j↔k) tem o mesmo custo total.
            let ambiguo = resto_nfe.iter().any(|&k| {
                if k == j || self.enquadramento_nfe(k) == enq_j {
                    return false;
                }
                let peso_ik = escala.peso_total(efd_c[i], nfe_c[k], self.desempate(i, k));
                match dono_nfe.get(&k) {
                    None => peso_ik == peso_ij,
                    Some(&i_outro) => {
                        let peso_ok =
                            escala.peso_total(efd_c[i_outro], nfe_c[k], self.desempate(i_outro, k));
                        let peso_oj =
                            escala.peso_total(efd_c[i_outro], nfe_c[j], self.desempate(i_outro, j));
                        peso_ik + peso_oj == peso_ij + peso_ok
                    }
                }
            });

            pares.push(Par {
                efd: self.linhas_efd[i],
                nfe: (!ambiguo).then_some(self.linhas_nfe[j]),
                nota: None,
                grupo_base_zero: None,
                grupo_zero_lc224: None,
            });
        }

        pares.sort_by_key(|par| par.efd);

        Ok(pares)
    }

    /// Munkres restrito aos itens indicados; devolve os índices originais.
    fn parear_itens(&self, efd: &[usize], nfe: &[usize]) -> JoinResult<Vec<(usize, usize)>> {
        let valores_efd: Vec<f64> = efd.iter().map(|&i| self.valores_efd[i]).collect();
        let valores_nfe: Vec<f64> = nfe.iter().map(|&j| self.valores_nfe[j]).collect();

        let pares = munkres_assignments(&valores_efd, &valores_nfe, |i, j| {
            self.desempate(efd[i], nfe[j])
        })
        .map_err(|erro| self.erro(&erro.to_string()))?;

        Ok(pares.into_iter().map(|(i, j)| (efd[i], nfe[j])).collect())
    }

    /// Observação informativa de um grupo conciliado (sem pendência manual).
    fn nota(&self, grupo: &Grupo, grupo_misto: bool) -> String {
        let base = format!(
            "Soma do NCM {} confere (itens: {} na EFD, {} no documento)",
            grupo.ncm,
            grupo.efd.len(),
            grupo.nfe.len()
        );
        if grupo_misto {
            format!("{base}; grupo com regimes distintos")
        } else {
            base
        }
    }

    fn erro(&self, motivo: &str) -> JoinError {
        JoinError::Other(format!("Pareamento da chave '{}': {motivo}", self.chave))
    }
}

/// Extrai a lista da posição `indice` de uma coluna.
fn extrair_lista<T>(
    listas: &ListChunked,
    indice: usize,
    converter: impl Fn(&Series) -> PolarsResult<Vec<T>>,
) -> JoinResult<Vec<T>> {
    match listas.get_as_series(indice) {
        Some(serie) => Ok(converter(&serie)?),
        None => Err(erro_de_nulo(listas, indice)),
    }
}

/// Como [`extrair_lista`], sem admitir valores nulos dentro da lista.
fn extrair_lista_sem_nulos<T>(
    listas: &ListChunked,
    indice: usize,
    converter: impl Fn(&Series) -> PolarsResult<Vec<Option<T>>>,
) -> JoinResult<Vec<T>> {
    extrair_lista(listas, indice, converter)?
        .into_iter()
        .collect::<Option<Vec<T>>>()
        .ok_or_else(|| erro_de_nulo(listas, indice))
}

/// Extrai uma lista opcional de coluna opcional; devolve `vec![None; fallback_len]` se ausente.
fn extrair_lista_opcional<T: Clone>(
    opt_listas: Option<&ListChunked>,
    indice: usize,
    fallback_len: usize,
    converter: impl Fn(&Series) -> PolarsResult<Vec<Option<T>>>,
) -> JoinResult<Vec<Option<T>>> {
    match opt_listas {
        Some(listas) => match listas.get_as_series(indice) {
            Some(serie) if serie.dtype() == &DataType::Null => Ok(vec![None; serie.len()]),
            Some(serie) => Ok(converter(&serie)?),
            None => Err(erro_de_nulo(listas, indice)),
        },
        None => Ok(vec![None; fallback_len]),
    }
}

fn erro_de_nulo(listas: &ListChunked, indice: usize) -> JoinError {
    let nome = listas.name();
    JoinError::Other(format!("Valor nulo na coluna '{nome}', posição {indice}"))
}

/// Lê, linha a linha, os documentos do DataFrame agrupado por chave.
fn ler_documentos(dataframe: &DataFrame) -> JoinResult<Vec<Documento>> {
    let lista = |nome: &str| -> PolarsResult<&ListChunked> { dataframe.column(nome)?.list() };
    let lista_opt = |nome: &str| -> PolarsResult<Option<&ListChunked>> {
        match dataframe.column(nome) {
            Ok(col) => Ok(Some(col.list()?)),
            Err(_) => Ok(None),
        }
    };

    let chaves = dataframe.column(coluna(Left, "chave"))?.str()?;
    let linhas_efd = lista(coluna(Left, "count_lines"))?;
    let linhas_nfe = lista(coluna(Right, "count_lines"))?;
    let valores_efd = lista(VALORES_EFD)?;
    let valores_nfe = lista(VALORES_NFE)?;
    let ncms_efd = lista(coluna(Left, "ncm"))?;
    let ncms_nfe = lista(coluna(Right, "ncm"))?;

    let descricoes_efd = lista_opt(coluna(Left, "item_desc"))?;
    let descricoes_nfe = lista_opt(coluna(Right, "descricao_mercadoria"))?;
    let aliq_pis_nfe = lista_opt(coluna(Right, "aliq_pis"))?;
    let aliq_cof_nfe = lista_opt(coluna(Right, "aliq_cof"))?;
    let origens_nfe = lista_opt(coluna(Right, "origem"))?;
    let regimes_nfe = lista_opt(coluna(Right, "regime_tributario"))?;
    let cfops_nfe = lista_opt(coluna(Right, "cfop"))?;

    let u64s = |s: &Series| Ok(s.u64()?.iter().collect());
    let i16s = |s: &Series| Ok(s.cast(&DataType::Int16)?.i16()?.iter().collect());
    let i64s = |s: &Series| Ok(s.cast(&DataType::Int64)?.i64()?.iter().collect());
    let f64s = |s: &Series| Ok(s.cast(&DataType::Float64)?.f64()?.iter().collect());
    let textos = |s: &Series| Ok(s.str()?.iter().map(|t| t.map(str::to_string)).collect());
    let textos_norm = |s: &Series| {
        Ok(s.str()?
            .iter()
            .map(|t| t.and_then(normalizar_texto))
            .collect())
    };

    chaves
        .iter()
        .enumerate()
        .map(|(indice, chave)| {
            let chave = chave.ok_or_else(|| JoinError::Other("Chave nula".into()))?;
            let l_efd = extrair_lista_sem_nulos(linhas_efd, indice, u64s)?;
            let l_nfe = extrair_lista_sem_nulos(linhas_nfe, indice, u64s)?;
            let (n_efd, n_nfe) = (l_efd.len(), l_nfe.len());

            Ok(Documento {
                chave: chave.to_string(),
                linhas_efd: l_efd,
                linhas_nfe: l_nfe,
                valores_efd: extrair_lista_sem_nulos(valores_efd, indice, f64s)?,
                valores_nfe: extrair_lista_sem_nulos(valores_nfe, indice, f64s)?,
                ncms_efd: extrair_lista(ncms_efd, indice, textos)?,
                ncms_nfe: extrair_lista(ncms_nfe, indice, textos)?,
                descricoes_efd: extrair_lista_opcional(descricoes_efd, indice, n_efd, textos_norm)?,
                descricoes_nfe: extrair_lista_opcional(descricoes_nfe, indice, n_nfe, textos_norm)?,
                aliq_pis_nfe: extrair_lista_opcional(aliq_pis_nfe, indice, n_nfe, f64s)?,
                aliq_cof_nfe: extrair_lista_opcional(aliq_cof_nfe, indice, n_nfe, f64s)?,
                origens_nfe: extrair_lista_opcional(origens_nfe, indice, n_nfe, textos)?,
                regimes_nfe: extrair_lista_opcional(regimes_nfe, indice, n_nfe, i16s)?,
                cfops_nfe: extrair_lista_opcional(cfops_nfe, indice, n_nfe, i64s)?,
            })
        })
        .collect()
}

/// Correlaciona as linhas da EFD com as dos Documentos Fiscais, chave a chave.
///
/// Execução em paralelo (Rayon): cada documento é independente; falha em uma chave
/// interrompe o conjunto com mensagem que identifica a chave.
///
/// Pré-aloca os vetores de saída com a soma dos comprimentos, evitando realocações
/// no zip final documento × pares.
pub(crate) fn correlacionar_linhas(dataframe: &DataFrame) -> JoinResult<DataFrame> {
    let documentos = ler_documentos(dataframe)?;

    let pares: Vec<Vec<Par>> = documentos
        .par_iter()
        .map(Documento::parear)
        .collect::<JoinResult<_>>()?;

    let total: usize = pares.iter().map(Vec::len).sum();
    let mut chaves: Vec<&str> = Vec::with_capacity(total);
    let mut linhas_efd: Vec<u64> = Vec::with_capacity(total);
    let mut linhas_nfe: Vec<Option<u64>> = Vec::with_capacity(total);
    let mut notas: Vec<Option<String>> = Vec::with_capacity(total);
    let mut grupos_base: Vec<Option<&str>> = Vec::with_capacity(total);
    let mut grupos_lc224: Vec<Option<bool>> = Vec::with_capacity(total);

    for (documento, pares_do_documento) in documentos.iter().zip(pares) {
        for par in pares_do_documento {
            chaves.push(&documento.chave);
            linhas_efd.push(par.efd);
            linhas_nfe.push(par.nfe);
            notas.push(par.nota);
            grupos_base.push(par.grupo_base_zero);
            grupos_lc224.push(par.grupo_zero_lc224);
        }
    }

    let correlacoes = df! {
        coluna(Left, "chave") => chaves,
        coluna(Left, "count_lines") => linhas_efd,
        coluna(Right, "count_lines") => linhas_nfe,
        NOTA_DO_PAREAMENTO => notas,
        GRUPO_BASE_ZERO => grupos_base,
        GRUPO_ZERO_LC224 => grupos_lc224,
    }?;

    println!("Correlação entre as linhas da EFD e dos Documentos Fiscais:\n{correlacoes}\n");

    Ok(correlacoes)
}

#[cfg(test)]
#[path = "../tests/pareamento/correlacao.rs"]
mod tests_correlacao;
