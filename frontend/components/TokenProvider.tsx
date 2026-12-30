"use client";

import { createContext, useCallback, useContext, useEffect, useMemo, useState } from "react";
import type { ReactNode } from "react";
import { readToken, removeStoredToken, storeToken } from "@/lib/api";

interface TokenContextValue {
  token: string;
  loaded: boolean;
  saveToken: (token: string) => void;
  clearToken: () => void;
}

const TokenContext = createContext<TokenContextValue | null>(null);

export function TokenProvider({ children }: { children: ReactNode }) {
  const [token, setToken] = useState("");
  const [loaded, setLoaded] = useState(false);

  useEffect(() => {
    setToken(readToken());
    setLoaded(true);
  }, []);

  const saveToken = useCallback((value: string) => {
    storeToken(value);
    setToken(value);
  }, []);

  const clearToken = useCallback(() => {
    removeStoredToken();
    setToken("");
  }, []);

  const value = useMemo(
    () => ({ token, loaded, saveToken, clearToken }),
    [token, loaded, saveToken, clearToken],
  );

  return <TokenContext.Provider value={value}>{children}</TokenContext.Provider>;
}

export function useToken(): TokenContextValue {
  const context = useContext(TokenContext);
  if (!context) throw new Error("useToken must be used inside TokenProvider");
  return context;
}
