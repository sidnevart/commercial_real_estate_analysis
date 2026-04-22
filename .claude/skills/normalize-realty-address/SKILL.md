---
name: normalize-realty-address
description: Use this when Moscow or Moscow-region commercial real-estate addresses parse into bad city, district, locality, or street fields, especially for GO/g.o. prefixes, villages, municipal districts, or noisy reverse-geocoder labels.
---

# Normalize Realty Address

## Goal

Preserve the useful parts of Moscow and Moscow-region addresses so CIAN search URLs and radius filters target the right locality.

## Workflow

1. Start from the raw user address and the geocoder response.
2. Keep district, city, locality, village, settlement, and street as separate concepts.
3. Normalize `городской округ`, `г.о.`, and similar prefixes without losing the actual locality.
4. For villages and settlements, avoid forcing the nearest city into the street field.
5. Compare the generated CIAN query with the final distance-filtered analogs.
6. Add a regression with the exact failing address before changing shared parsing logic.

## Moscow region cases to protect

- Balashikha and villages inside Balashikha urban district.
- Lyubertsy street addresses.
- Domodedovo, Odintsovo, Podolsk, Khimki, Krasnogorsk, Vidnoe segment smoke cases.

## Success criteria

The normalized address should produce a CIAN query broad enough to find candidates, while the final distance/radius layer keeps only nearby relevant offers.
