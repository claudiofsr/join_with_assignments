use std::collections::HashMap;

use pathfinding::prelude::{Matrix, MatrixFormatError, kuhn_munkres_min};
use serde::{Deserialize, Serialize};

use crate::{JoinError, JoinResult};

/// Limite máximo aceito por item em centavos (`R$ 1000 trilhões` ou 1 quatrilhão).
const MAX_CENTAVOS: f64 = 1e17;

/// Critérios de desempate entre itens de mesmo valor, em ordem estrita de prioridade:
/// `NCM > Descrição` (`Nº do Item` não é usado por sofrer renumeração em ERPs).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Desempate {
    pub mesmo_ncm: bool,
    pub mesma_descricao: bool,
}

impl Desempate {
    /// Penalidade lexicográfica na base `base` (`> linhas`): menor é melhor.
    ///
    /// Como `base` supera o número de pares, a descrição nunca compensa a perda
    /// de NCM nem qualquer diferença de valor.
    #[inline]
    pub(crate) fn penalidade(self, base: i128) -> i128 {
        // 0 = critério satisfeito (melhor); 1 = não satisfeito (pior).
        let p_ncm = i128::from(!self.mesmo_ncm);
        let p_desc = i128::from(!self.mesma_descricao);
        // NCM ocupa o dígito "alto"; descrição o "baixo". NCM sempre manda.
        p_ncm * base + p_desc
    }
}

/// Escala lexicográfica única para a matriz de pesos do algoritmo húngaro.
///
/// Ordem de prioridade estrita:
/// 1. `custo_valor` (casamento exato ao centavo -> soma mínima das diferenças em centavos);
/// 2. `Desempate` (`NCM > Descrição`);
/// 3. `isqrt(delta_c)` (desempate côncavo determinístico para intervalos disjuntos).
///
/// A composição multiplica cada nível por uma base maior que o máximo do nível
/// inferior, garantindo que nenhum desempate "compre" R$ 0,01 de diferença de valor.
///
/// Complexidade de `peso_total`: O(1). A escala é calculada uma vez por matriz.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EscalaMunkres {
    pub folga_c: i128,
    pub base_desempate: i128,
    pub escala_desempate: i128,
    pub base_concavo: i128,
}

impl EscalaMunkres {
    pub(crate) fn new(linhas: usize, folga_c: i128) -> Self {
        // base > nº de linhas => penalidade de descrição < 1 "unidade" de NCM.
        let base_desempate = linhas as i128 + 1;
        // escala_desempate cobre o intervalo inteiro de (NCM, descrição).
        let escala_desempate = base_desempate * base_desempate;
        // isqrt(folga) limita o desempate côncavo; base_concavo o isola do nível acima.
        let max_isqrt = isqrt_i128(folga_c.saturating_mul(2).max(1));
        let base_concavo = linhas as i128 * (max_isqrt + 1) + 1;
        Self {
            folga_c,
            base_desempate,
            escala_desempate,
            base_concavo,
        }
    }

    /// Peso composto de parear `a_c` com `b_c` (ambos em centavos) sob `desempate`.
    ///
    /// Fórmula (menor = melhor):
    ///   ((custo_valor * escala_desempate + penalidade_NCM_desc) * base_concavo) + isqrt(|a-b|)
    #[inline]
    pub(crate) fn peso_total(self, a_c: i128, b_c: i128, desempate: Desempate) -> i128 {
        let d = (a_c - b_c).abs();
        let custo_valor = custo_valor_centavos(d, self.folga_c);
        let pen = desempate.penalidade(self.base_desempate);
        (custo_valor * self.escala_desempate + pen) * self.base_concavo + isqrt_i128(d)
    }
}

/// Converte reais para centavos inteiros exatos, rejeitando valores não finitos ou extremos.
#[inline]
pub(super) fn para_centavos(valor: f64) -> JoinResult<i128> {
    let centavos = (valor * 100.0).round();
    if centavos.is_finite() && centavos.abs() <= MAX_CENTAVOS {
        Ok(centavos as i128)
    } else {
        Err(JoinError::I64OutOfBounds { value: centavos })
    }
}

/// Raiz quadrada inteira (floor) para `n >= 0` — desempate côncavo estável.
///
/// Newton/Heron em inteiros: O(log n) iterações, tipicamente < 10 para centavos fiscais.
#[inline]
fn isqrt_i128(n: i128) -> i128 {
    if n <= 0 {
        return 0;
    }
    let mut x = n;
    let mut y = (x + 1) >> 1;
    while y < x {
        x = y;
        y = (x + n / x) >> 1;
    }
    x
}

/// Custo de valor em centavos inteiros exatos (livre de ruído `f64`).
///
/// - `d == 0`: `0` (casamento exato ao centavo);
/// - `d > 0`: `M + d`, com `M = max(folga_c, 1)`.
///
/// Maximiza o número de casamentos exatos e, entre os demais itens, minimiza
/// rigorosamente a soma absoluta das diferenças sem distorções de limiar.
/// Estritamente subaditiva (`f(a + b) < f(a) + f(b)` para todo `a, b > 0`),
/// garantindo a exatidão matemática da pré-fixação.
#[inline]
pub(super) fn custo_valor_centavos(d: i128, folga_c: i128) -> i128 {
    // Exato → custo 0 (máxima prioridade). Qualquer diferença paga M + d.
    if d == 0 { 0 } else { folga_c.max(1) + d }
}

/// Peso, em unidade inteira, para exibição didática do custo entre dois valores em reais.
#[cfg(test)]
pub(super) fn peso(a: f64, b: f64, folga: f64) -> JoinResult<i64> {
    let a_c = para_centavos(a)?;
    let b_c = para_centavos(b)?;
    let folga_c = para_centavos(folga)?;
    let custo = custo_valor_centavos((a_c - b_c).abs(), folga_c);
    i64::try_from(custo).map_err(|_| JoinError::I64OutOfBounds {
        value: custo as f64,
    })
}

/**
Pareia os valores de duas listas pelo algoritmo de Kuhn-Munkres (Húngaro),
que resolve de forma ótima o problema de atribuição de custo mínimo.

1. Pares com valor idêntico ao centavo e multiplicidade única nos dois lados são
   pré-fixados em `O((m + n) log(m + n))` — garantidos no ótimo global pela
   subaditividade estrita do custo.
2. Os itens residuais são pareados por Kuhn-Munkres (`custo_valor > NCM > Descrição > isqrt`).

Complexidade dominante: O(L²·C) no residual, com L = min(m,n) e C = max(m,n).
Em documentos fiscais típicos (dezenas de itens), o custo é irrelevante; a pré-fixação
reduz L e C antes da matriz.

Devolve os pares `(índice em efd, índice em nfe)`, ordenados pelo índice da EFD.
São `min(efd.len(), nfe.len())` pares: os itens excedentes da lista maior ficam sem par.

```rust
# use join_with_assignments::{Desempate, JoinResult, munkres_assignments};
# fn main() -> JoinResult<()> {
let (ncm_efd, ncm_nfe) = (["2222"], ["1111", "2222"]);
let criterio = |i: usize, j: usize| Desempate {
    mesmo_ncm: ncm_efd[i] == ncm_nfe[j],
    ..Default::default()
};

// Os dois itens do documento têm o mesmo valor: vale o de mesmo NCM.
let pares = munkres_assignments(&[10.0], &[10.0, 10.0], criterio)?;
assert_eq!(pares, vec![(0, 1)]);
# Ok(())
# }
```
*/
pub fn munkres_assignments(
    efd: &[f64],
    nfe: &[f64],
    criterio: impl Fn(usize, usize) -> Desempate,
) -> JoinResult<Vec<(usize, usize)>> {
    if efd.is_empty() || nfe.is_empty() {
        return Ok(Vec::new());
    }

    // Trabalhamos só em centavos i128: a matriz de pesos não sofre ruído de f64.
    let efd_c: Vec<i128> = efd
        .iter()
        .copied()
        .map(para_centavos)
        .collect::<JoinResult<_>>()?;
    let nfe_c: Vec<i128> = nfe
        .iter()
        .copied()
        .map(para_centavos)
        .collect::<JoinResult<_>>()?;
    // folga_c = maior |valor| em centavos; usado como M no custo subaditivo.
    let folga_c = efd_c
        .iter()
        .chain(nfe_c.iter())
        .fold(0i128, |maior, &v| maior.max(v.abs()));

    // Pré-fixação exata: valor idêntico com ocorrência única em ambos os lados.
    // Subaditividade do custo garante que esses pares pertencem ao ótimo global.
    let (mut pares, resto_efd, resto_nfe) = pre_fixar_pares_exatos(&efd_c, &nfe_c);

    if !resto_efd.is_empty() && !resto_nfe.is_empty() {
        let efd_res: Vec<i128> = resto_efd.iter().map(|&i| efd_c[i]).collect();
        let nfe_res: Vec<i128> = resto_nfe.iter().map(|&j| nfe_c[j]).collect();

        // Matriz retangular: lista menor nas linhas (pathfinding exige).
        // Alocação única de L·C pesos i128; L e C já reduzidos pela pré-fixação.
        let (pesos, _) = montar_matriz_de_pesos(&efd_res, &nfe_res, folga_c, |a, b| {
            criterio(resto_efd[a], resto_nfe[b])
        })?;
        // kuhn_munkres_min devolve (custo_total, atribuição linha → coluna).
        let (_custo_total, atribuicoes) = kuhn_munkres_min(&pesos);

        // Reserva evita realocações no empilhamento residual + pré-fixados.
        pares.reserve(atribuicoes.len());
        for (linha, coluna) in atribuicoes.into_iter().enumerate() {
            // Converte coordenadas da matriz de volta aos índices originais.
            let (a, b) = posicao(&efd_res, &nfe_res, linha, coluna);
            pares.push((resto_efd[a], resto_nfe[b]));
        }
    }

    // Ordem estável pelo índice EFD (determinismo para testes e abas).
    pares.sort_unstable();

    Ok(pares)
}

/// Extrai pares cujo valor em centavos aparece uma única vez na EFD e uma única vez na NF-e.
///
/// Se o valor se repete em qualquer lado, o mapa marca `None` e o item fica para o Munkres.
/// Complexidade: O((m+n) log) esperada (HashMap).
fn pre_fixar_pares_exatos(
    efd_c: &[i128],
    nfe_c: &[i128],
) -> (Vec<(usize, usize)>, Vec<usize>, Vec<usize>) {
    // valor → Some(índice) se único; None se repetido.
    let mut mapa_efd: HashMap<i128, Option<usize>> = HashMap::with_capacity(efd_c.len());
    for (i, &v) in efd_c.iter().enumerate() {
        mapa_efd
            .entry(v)
            .and_modify(|e| *e = None)
            .or_insert(Some(i));
    }

    let mut mapa_nfe: HashMap<i128, Option<usize>> = HashMap::with_capacity(nfe_c.len());
    for (j, &v) in nfe_c.iter().enumerate() {
        mapa_nfe
            .entry(v)
            .and_modify(|e| *e = None)
            .or_insert(Some(j));
    }

    let mut fixo_efd = vec![false; efd_c.len()];
    let mut fixo_nfe = vec![false; nfe_c.len()];
    // No pior caso todos os valores únicos casam; reserva evita growth geométrico.
    let mut pares = Vec::with_capacity(efd_c.len().min(nfe_c.len()));

    for (i, &v) in efd_c.iter().enumerate() {
        // Só fixa se o valor é único nos dois lados.
        if let (Some(Some(_)), Some(Some(j))) = (mapa_efd.get(&v), mapa_nfe.get(&v)) {
            fixo_efd[i] = true;
            fixo_nfe[*j] = true;
            pares.push((i, *j));
        }
    }

    let resto_efd: Vec<usize> = (0..efd_c.len()).filter(|&i| !fixo_efd[i]).collect();
    let resto_nfe: Vec<usize> = (0..nfe_c.len()).filter(|&j| !fixo_nfe[j]).collect();
    (pares, resto_efd, resto_nfe)
}

/// Converte entre a posição `(linha, coluna)` da matriz e `(índice em efd, índice em nfe)`.
///
/// Quando a NF-e é a lista menor, as linhas da matriz são NF-e e as colunas EFD —
/// por isso a troca de eixos. Função pura O(1).
#[inline]
fn posicao<T>(efd: &[T], nfe: &[T], a: usize, b: usize) -> (usize, usize) {
    if efd.len() > nfe.len() {
        (b, a)
    } else {
        (a, b)
    }
}

/// Monta a matriz de pesos em centavos inteiros com a lista menor nas linhas.
///
/// Aloca exatamente `linhas * colunas` pesos; sem realocação intermediária.
fn montar_matriz_de_pesos(
    efd_c: &[i128],
    nfe_c: &[i128],
    folga_c: i128,
    criterio: impl Fn(usize, usize) -> Desempate,
) -> JoinResult<(Matrix<i128>, EscalaMunkres)> {
    let linhas = efd_c.len().min(nfe_c.len());
    let colunas = efd_c.len().max(nfe_c.len());
    let escala = EscalaMunkres::new(linhas, folga_c);

    let mut pesos: Vec<i128> = Vec::with_capacity(linhas * colunas);

    for linha in 0..linhas {
        for coluna in 0..colunas {
            let (i, j) = posicao(efd_c, nfe_c, linha, coluna);
            pesos.push(escala.peso_total(efd_c[i], nfe_c[j], criterio(i, j)));
        }
    }

    let matriz =
        Matrix::from_vec(linhas, colunas, pesos).map_err(|source: MatrixFormatError| {
            JoinError::MatrixCreationError {
                source,
                slice_a_len: efd_c.len(),
                slice_b_len: nfe_c.len(),
            }
        })?;
    Ok((matriz, escala))
}

/// Versão utilizada pelos testes de propriedade para validar otimalidade da matriz completa.
#[cfg(test)]
fn matriz_de_pesos(
    efd: &[f64],
    nfe: &[f64],
    criterio: impl Fn(usize, usize) -> Desempate,
) -> JoinResult<Matrix<i128>> {
    let efd_c: Vec<i128> = efd
        .iter()
        .copied()
        .map(para_centavos)
        .collect::<JoinResult<_>>()?;
    let nfe_c: Vec<i128> = nfe
        .iter()
        .copied()
        .map(para_centavos)
        .collect::<JoinResult<_>>()?;
    let folga_c = efd_c
        .iter()
        .chain(nfe_c.iter())
        .fold(0i128, |maior, &v| maior.max(v.abs()));
    let (matriz, _) = montar_matriz_de_pesos(&efd_c, &nfe_c, folga_c, criterio)?;
    Ok(matriz)
}

/// Execute os testes com:
/// cargo test -- --show-output tests_munkres
#[cfg(test)]
#[path = "../tests/pareamento/munkres.rs"]
mod tests_munkres;
