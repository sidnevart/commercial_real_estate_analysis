---
name: normalize-realty-address
description: Use when Moscow or Moscow region real-estate addresses are parsed into bad city, district, or street values, especially for GO/g.o. prefixes, villages, municipal districts, or noisy reverse-geocoder locality labels.
---

# Normalize Realty Address

## Goal
Turn a user-facing address into a stable search tuple:
- `city`
- `district`
- `street`
- `lot_coords`

## Rules
1. Separate display address from search location.
2. Do not trust reverse geocoder district blindly.
3. Locality-like chunks must not become street.
4. For Moscow region, prefer municipality over micro-locality.
5. Зеленоград is Moscow, not Moscow region.

## Bad district examples for Moscow
- `историческая местность ...`
- `микрорайон ...`
- `жк ...`
- `квартал ...`
- `территория ...`

## Bad street prefixes
- `городской округ`
- `муниципальный округ`
- `ГО`
- `г.о.`
- `деревня`
- `д.`
- `посёлок`
- `пос.`
- `село`
- `промзона`
- `индустриальный парк`
- `логистический парк`

## Workflow
1. Inspect logs for raw address, normalized address, city, district, street, live URL.
2. Fix sanitization before touching radius or locality business rules.
3. Add regression test on the exact address.
4. Re-run exact-case locally and on server.

## Mandatory smoke cases
- `Россия, Москва, улица Миклухо-Маклая, 18/2`
- `Россия, Московская область, городской округ Балашиха, деревня Пуршево`
- `Московская область, Люберцы, ... ул. Барыкина, 3`
