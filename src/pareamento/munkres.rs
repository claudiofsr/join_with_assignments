use pathfinding::prelude::{Matrix, MatrixFormatError, kuhn_munkres_min};

use crate::{JoinError, JoinResult};

/// Maior peso admitido (em centésimos) para um par de valores.
const PESO_MAXIMO: f64 = 1e17;

/**
Pareia os valores de duas listas pelo algoritmo de Kuhn-Munkres (Húngaro),
que resolve de forma ótima o problema de atribuição de custo mínimo.

`mesmo_ncm(i, j)` informa se o item `i` da EFD e o item `j` do Documento Fiscal têm o
mesmo NCM. É apenas critério de desempate: entre os pareamentos de menor custo de
valores, escolhe o que reúne mais pares de mesmo NCM.

Devolve os pares `(índice em efd, índice em nfe)`, ordenados pelo índice da EFD.
São `min(efd.len(), nfe.len())` pares: os itens excedentes da lista maior ficam sem par.

A biblioteca [PathFinding](https://docs.rs/pathfinding) exige que o número de linhas
da matriz não supere o de colunas. Por isso, a lista menor ocupa as linhas.
Com `m <= n` itens, o custo é `O(m² n)`.

```rust
# use join_with_assignments::{munkres_assignments, JoinResult};
# fn main() -> JoinResult<()> {
let (ncm_efd, ncm_nfe) = (["2222"], ["1111", "2222"]);
let mesmo_ncm = |i: usize, j: usize| ncm_efd[i] == ncm_nfe[j];

// Os dois itens do documento têm o mesmo valor: vale o de mesmo NCM.
let pares = munkres_assignments(&[10.0], &[10.0, 10.0], mesmo_ncm)?;
assert_eq!(pares, vec![(0, 1)]);
# Ok(())
# }
```
*/
pub fn munkres_assignments(
    efd: &[f64],
    nfe: &[f64],
    mesmo_ncm: impl Fn(usize, usize) -> bool,
) -> JoinResult<Vec<(usize, usize)>> {
    if efd.is_empty() || nfe.is_empty() {
        return Ok(Vec::new());
    }

    let pesos = matriz_de_pesos(efd, nfe, mesmo_ncm)?;
    let (_custo_total, atribuicoes) = kuhn_munkres_min(&pesos);

    let mut pares: Vec<(usize, usize)> = atribuicoes
        .into_iter()
        .enumerate()
        .map(|(linha, coluna)| posicao(efd, nfe, linha, coluna))
        .collect();

    pares.sort_unstable();

    Ok(pares)
}

/// Converte entre a posição `(linha, coluna)` da matriz e `(índice em efd, índice em nfe)`.
///
/// Os índices são trocados quando a EFD tem mais itens (e, portanto, ocupa as colunas).
fn posicao(efd: &[f64], nfe: &[f64], a: usize, b: usize) -> (usize, usize) {
    if efd.len() > nfe.len() {
        (b, a)
    } else {
        (a, b)
    }
}

/// Monta a matriz de pesos, com a lista menor nas linhas.
///
/// Cada peso é `custo dos valores x escala + (0 se mesmo NCM, senão 1)`.
/// Como a escala supera a soma máxima dos desempates, o NCM nunca compensa
/// diferença alguma de valores.
fn matriz_de_pesos(
    efd: &[f64],
    nfe: &[f64],
    mesmo_ncm: impl Fn(usize, usize) -> bool,
) -> JoinResult<Matrix<i128>> {
    let linhas = efd.len().min(nfe.len());
    let colunas = efd.len().max(nfe.len());
    let escala = linhas as i128 + 1;

    // Folga igual ao maior valor absoluto das duas listas.
    let folga = efd
        .iter()
        .chain(nfe)
        .fold(0.0, |maior: f64, valor| maior.max(valor.abs()));

    let mut pesos: Vec<i128> = Vec::with_capacity(linhas * colunas);

    for linha in 0..linhas {
        for coluna in 0..colunas {
            let (i, j) = posicao(efd, nfe, linha, coluna);
            let custo = i128::from(peso(efd[i], nfe[j], folga)?);
            pesos.push(custo * escala + i128::from(!mesmo_ncm(i, j)));
        }
    }

    Matrix::from_vec(linhas, colunas, pesos).map_err(|source: MatrixFormatError| {
        JoinError::MatrixCreationError {
            source,
            slice_a_len: linhas,
            slice_b_len: colunas,
        }
    })
}

/// Peso, em centésimos, de parear os valores `a` e `b`.
///
/// Diferenças menores que 1,00 crescem proporcionalmente até a folga;
/// as demais recebem a folga por inteiro.
fn peso(a: f64, b: f64, folga: f64) -> JoinResult<i64> {
    let delta = (a - b).abs();

    let custo = if delta < 1.0 {
        delta * (1.0 + folga)
    } else {
        delta + folga
    };

    let centesimos = (custo * 100.0).round();

    // `as` converteria NaN em 0 (par "perfeito"): valores não finitos são erro.
    if centesimos.is_finite() && centesimos <= PESO_MAXIMO {
        Ok(centesimos as i64)
    } else {
        Err(JoinError::I64OutOfBounds { value: centesimos })
    }
}

/// Execute os testes com:
/// cargo test -- --show-output tests_munkres
#[cfg(test)]
#[path = "../tests/pareamento/munkres.rs"]
mod tests_munkres;
