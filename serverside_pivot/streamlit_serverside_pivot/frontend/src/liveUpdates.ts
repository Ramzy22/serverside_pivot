import type { PivotWorkspaceProps } from '@pivot/react';

export type PivotConfiguration = Omit<PivotWorkspaceProps, 'transport' | 'onStateChange'>;

/**
 * Point live updates at the pivot's own API, with the same access headers as
 * every other request of the pivot. Left as given, they went to the page
 * server's /v1/runtime, which has no such route, without the session's grant.
 */
export const withLiveUpdates = (
    configuration: PivotConfiguration,
    endpoint: string,
    transportHeaders?: Record<string, string>,
): PivotConfiguration => {
    const streaming = configuration.streamingConfig;
    if (!streaming?.enabled) return configuration;
    return {
        ...configuration,
        streamingConfig: {
            transport: 'sse',
            subscriptionEndpoint: `${endpoint}/subscription`,
            streamEndpoint: `${endpoint}/stream`,
            ...streaming,
            headers: { ...transportHeaders, ...streaming.headers },
        },
    };
};
