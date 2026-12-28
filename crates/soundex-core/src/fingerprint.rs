/// Computes Chromaprint similarity in `[0.0, 1.0]` allowing a small frame alignment offset.
pub fn score_fingerprint(query: &[i32], candidate: &[i32]) -> f32 {
    if query.is_empty() || candidate.is_empty() {
        return 0.0;
    }
    let max_offset: isize = 8;
    let mut best = 0.0_f32;

    for offset in -max_offset..=max_offset {
        let (q_start, c_start) = if offset >= 0 {
            (offset as usize, 0usize)
        } else {
            (0usize, (-offset) as usize)
        };
        if q_start >= query.len() || c_start >= candidate.len() {
            continue;
        }
        let overlap = (query.len() - q_start).min(candidate.len() - c_start);
        if overlap < 8 && query.len() >= 8 && candidate.len() >= 8 {
            continue;
        }
        let bit_errors: u32 = query[q_start..q_start + overlap]
            .iter()
            .zip(&candidate[c_start..c_start + overlap])
            .map(|(a, b)| ((*a ^ *b) as u32).count_ones())
            .sum();
        let total_bits = (overlap * 32) as f32;
        let score = (1.0 - (bit_errors as f32 / total_bits)).clamp(0.0, 1.0);
        if score > best {
            best = score;
        }
    }

    best
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_and_shifted_fingerprints_score_high() {
        let fp: Vec<i32> = (0..32).map(|i| i * 0x0101_0101).collect();
        assert!((score_fingerprint(&fp, &fp) - 1.0).abs() < 1e-6);

        let shifted = fp[2..].to_vec();
        assert!((score_fingerprint(&fp, &shifted) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn unrelated_fingerprints_score_low() {
        let a = vec![0x0F0F_0F0F_u32 as i32; 32];
        let b = vec![0xF0F0_F0F0_u32 as i32; 32];
        assert!(score_fingerprint(&a, &b) < 0.1);
    }
}
