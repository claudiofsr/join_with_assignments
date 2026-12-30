//! Conciliação por soma: itens aglutinados ou repartidos na escrituração.
//!
//! A regra é deliberadamente restrita, para ser conferível à mão. Dentro de **um mesmo
//! documento** (chave) e de **um mesmo NCM**, se a soma de **todos** os itens da EFD for
//! igual, ao centavo, à soma de **todos** os itens do Documento Fiscal, as linhas daquele
//! NCM só podem ser pareadas entre si.
//!
//! Não se procuram subconjuntos de itens: combinações parciais podem somar o mesmo valor
//! por coincidência, e isso não sustentaria uma glosa.

use std::collections::BTreeMap;

/// Itens (índices) de um NCM cujas somas conferem nos dois lados.
#[derive(Debug, PartialEq)]
pub(super) struct Grupo {
    pub ncm: String,
    pub efd: Vec<usize>,
    pub nfe: Vec<usize>,
}

/// Grupos de um documento em que os totais conferem, mas os valores não se
/// correspondem um a um (houve aglutinação ou repartição).
///
/// Fluxo:
/// 1. Agrupa índices por NCM (EFD e NF-e).
/// 2. Para cada NCM, converte valores em centavos ordenados.
/// 3. Mantém o grupo só se as listas diferem (não é 1-a-1 trivial) e as somas
///    em centavos são iguais.
pub(super) fn grupos_conciliados(
    valores_efd: &[f64],
    ncms_efd: &[Option<String>],
    valores_nfe: &[f64],
    ncms_nfe: &[Option<String>],
) -> Vec<Grupo> {
    // BTreeMap mantém NCM em ordem estável (determinismo nos testes).
    let mut por_ncm: BTreeMap<&str, (Vec<usize>, Vec<usize>)> = BTreeMap::new();

    for (i, ncm) in ncms_efd.iter().enumerate() {
        if let Some(ncm) = ncm {
            por_ncm.entry(ncm).or_default().0.push(i);
        }
    }
    for (j, ncm) in ncms_nfe.iter().enumerate() {
        if let Some(ncm) = ncm {
            por_ncm.entry(ncm).or_default().1.push(j);
        }
    }

    por_ncm
        .into_iter()
        .filter(|(_, (efd, nfe))| {
            // Listas de centavos ordenados; comparação e soma em i64.
            let (a, b) = (centavos(valores_efd, efd), centavos(valores_nfe, nfe));
            !a.is_empty()
                && !b.is_empty()
                && a != b // se idênticas, o Munkres já resolve 1-a-1
                && a.iter().sum::<i64>() == b.iter().sum::<i64>()
        })
        .map(|(ncm, (efd, nfe))| Grupo {
            ncm: ncm.to_string(),
            efd,
            nfe,
        })
        .collect()
}

/// Valores dos itens indicados, em centavos e ordenados.
fn centavos(valores: &[f64], indices: &[usize]) -> Vec<i64> {
    let mut lista: Vec<i64> = indices
        .iter()
        .map(|&i| (valores[i] * 100.0).round() as i64)
        .collect();
    lista.sort_unstable();
    lista
}

/// Execute os testes com:
/// cargo test -- --show-output --test-threads=1 tests_conciliacao
#[cfg(test)]
#[path = "../tests/pareamento/conciliacao.rs"]
mod tests_conciliacao;
