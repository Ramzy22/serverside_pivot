import { useEffect, useMemo, useRef, type Dispatch, type SetStateAction } from 'react';
import { MAX_PENDING_ROW_TRANSITIONS } from '../hooks/usePivotNormalization';

type Phase = 'hairline' | 'band';
type Pending = Map<string, Phase>;
type SetPending = Dispatch<SetStateAction<Pending>>;
type Timer = ReturnType<typeof setTimeout>;

export function createRowTransitions(setPending: SetPending, limit: number) {
    const timers = new Map<string, [Timer, Timer]>();
    function cancel(path: string) {
        const pair = timers.get(path);
        if (pair) {
            pair.forEach(timer => clearTimeout(timer));
            timers.delete(path);
        }
    }
    function dispose() {
        timers.forEach((_, path) => cancel(path));
    }
    function clear() {
        dispose();
        setPending(previous => previous.size ? new Map() : previous);
    }
    function update(path: string, phase?: Phase) {
        setPending(previous => {
            if (!phase && !previous.has(path)) return previous;
            const next = new Map(previous);
            if (phase) next.set(path, phase);
            else next.delete(path);
            if (next.size > limit) {
                const oldest = next.keys().next();
                if (!oldest.done) next.delete(oldest.value);
            }
            return next;
        });
    }
    function toggle(path: string, expanded: boolean) {
        cancel(path);
        if (!expanded) return update(path);
        // Suppress flashes on cache hits and escalate only on slower reads.
        timers.set(path, [
            setTimeout(() => update(path, 'hairline'), 80),
            setTimeout(() => {
                timers.delete(path);
                update(path, 'band');
            }, 250),
        ]);
    }
    return { clear, dispose, toggle };
}

export function useRowTransitions(setPending: SetPending) {
    // Retain one timer registry across renders even when the host wraps its setter.
    const setter = useRef(setPending);
    setter.current = setPending;
    const transitions = useMemo(() => createRowTransitions(
        update => setter.current(update), MAX_PENDING_ROW_TRANSITIONS,
    ), []);
    useEffect(() => transitions.dispose, [transitions]);
    return transitions;
}
