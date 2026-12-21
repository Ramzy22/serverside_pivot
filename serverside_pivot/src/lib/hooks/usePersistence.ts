import { useCallback } from 'react';

export function resolvePersistedViewState(explicitView: unknown, savedView: unknown, tableName: string | null) {
  if (explicitView !== null && explicitView !== undefined) return explicitView;
  if (!savedView || typeof savedView !== 'object' || !('version' in savedView) || !('table' in savedView) || !('state' in savedView) || Array.isArray(savedView) || savedView.version !== 1 ||
      savedView.table !== (tableName || null) || !savedView.state ||
      typeof savedView.state !== 'object' || Array.isArray(savedView.state)) return null;
  return savedView;
}

export function usePersistence(id: string, persistence: boolean | string | number, persistence_type: string) {
  const getStorage = useCallback(() => {
    if (persistence_type === 'local') return window.localStorage;
    if (persistence_type === 'session') return window.sessionStorage;
    return null;
  }, [persistence_type]);

  const load = useCallback((key: string, defaultValue: unknown) => {
    if (!persistence) return defaultValue;

    const storage = getStorage();
    if (!storage) return defaultValue;
    try {
      const saved = storage.getItem(`${id}-${key}`);
      return saved ? JSON.parse(saved) : defaultValue;
    } catch (e) {
      console.warn('Error loading persistence for', key, e);
      return defaultValue;
    }
  }, [id, persistence, getStorage]);

  const save = useCallback((key: string, value: unknown) => {
    if (!persistence) return;

    const storage = getStorage();
    if (!storage) return;
    try {
      storage.setItem(`${id}-${key}`, JSON.stringify(value));
    } catch (e) {
      console.warn('Error saving persistence for', key, e);
    }
  }, [id, persistence, getStorage]);

  return { load, save };
}
