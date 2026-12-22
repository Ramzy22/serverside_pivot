/** Simulated datasets for the playground. A fixed seed gives every visitor the same figures. */

export type Row = Record<string, string | number>;

export function random(seed: number): () => number {
    let state = seed >>> 0;
    return () => {
        state = (state + 0x6d2b79f5) >>> 0;
        let t = state;
        t = Math.imul(t ^ (t >>> 15), t | 1);
        t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
}

/** A normally distributed number (Box-Muller). */
export const gauss = (next: () => number): number =>
    Math.sqrt(-2 * Math.log(1 - next())) * Math.cos(2 * Math.PI * next());

const pick = <T,>(next: () => number, items: readonly T[]): T => items[Math.floor(next() * items.length)];

const DESKS: Record<string, Record<string, string[]>> = {
    Energy: { Power: ['DE Base Cal-27', 'FR Base Q1-27', 'UK Peak Feb-27'], Gas: ['TTF Jan-27', 'NBP Q1-27', 'THE Sum-27'], Oil: ['Brent Mar-27', 'WTI Feb-27', 'Gasoil Jan-27'] },
    Metals: { Precious: ['Gold Feb-27', 'Silver Mar-27', 'Platinum Apr-27'], Base: ['Copper 3M', 'Aluminium 3M', 'Zinc 3M'] },
    Equities: { 'Delta One': ['S&P 500 Fut', 'Euro Stoxx Fut', 'Nikkei Fut'], Volatility: ['VIX Jan-27', 'V2X Jan-27', 'SPX Dec-27 Call'] },
    Rates: { Swaps: ['EUR 10Y IRS', 'USD 5Y IRS', 'GBP 2Y IRS'], Govies: ['Bund Mar-27', 'UST 10Y Mar-27', 'Gilt Mar-27'] },
};

export function trading(count = 4000): Row[] {
    const next = random(7);
    const books = Object.entries(DESKS).flatMap(([asset, desks]) =>
        Object.entries(desks).flatMap(([desk, instruments]) => instruments.map(instrument => ({ asset, desk, instrument }))));
    return Array.from({ length: count }, (_, id) => {
        const { asset, desk, instrument } = pick(next, books);
        const exposure = Math.round(20_000 * Math.exp(1.1 * gauss(next)));
        return {
            id, asset_class: asset, desk, instrument, region: pick(next, ['EMEA', 'Americas', 'APAC']),
            exposure, pnl: Math.round(exposure * 0.02 * (gauss(next) + 0.25)),
        };
    });
}

export function sales(count = 20_000): Row[] {
    const next = random(11);
    const segments = { Enterprise: 5200, 'Mid-market': 1900, 'Small business': 420 } as const;
    const products: Record<string, number> = { Platform: 0.62, Analytics: 0.71, Integrations: 0.55, Support: 0.38 };
    const regions: Record<string, string[]> = { Americas: ['United States', 'Canada', 'Brazil'], Europe: ['Germany', 'France', 'United Kingdom'], 'Asia Pacific': ['Japan', 'Australia', 'Singapore'] };
    return Array.from({ length: count }, (_, id) => {
        const segment = pick(next, Object.keys(segments) as (keyof typeof segments)[]);
        const product = pick(next, Object.keys(products));
        const region = pick(next, Object.keys(regions));
        const quarter = Math.floor(next() * 8);
        const revenue = Math.round(segments[segment] * Math.exp(0.5 * gauss(next)) * (1 + 0.05 * quarter));
        return {
            id, segment, product, region, country: pick(next, regions[region]),
            quarter: `${2025 + Math.floor(quarter / 4)} Q${(quarter % 4) + 1}`,
            revenue, cost: Math.round(revenue * (1 - products[product] + 0.06 * gauss(next))),
        };
    });
}

export function cloud(count = 20_000): Row[] {
    const next = random(23);
    const services: Record<string, [string, number][]> = {
        Snowflake: [['Compute', 90], ['Storage', 14], ['Data transfer', 9]],
        BigQuery: [['Analysis', 70], ['Storage', 11], ['Streaming inserts', 16]],
        Databricks: [['Jobs', 62], ['SQL warehouse', 55], ['Model serving', 40]],
    };
    return Array.from({ length: count }, (_, id) => {
        const provider = pick(next, Object.keys(services));
        const [service, cost] = pick(next, services[provider]);
        const month = 1 + Math.floor(next() * 6);
        const spend = Math.round(cost * Math.exp(0.7 * gauss(next)) * (1 + 0.04 * month) * 100) / 100;
        return {
            id, provider, service, team: pick(next, ['Finance', 'Marketing', 'Risk', 'Data platform', 'Product']),
            environment: next() < 0.72 ? 'production' : 'development', month: `2026-${String(month).padStart(2, '0')}`,
            spend, budget: Math.round(cost * 1.55 * 100) / 100,
        };
    });
}
