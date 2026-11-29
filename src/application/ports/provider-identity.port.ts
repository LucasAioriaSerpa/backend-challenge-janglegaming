export interface ProviderIdentity {
  readonly providerId: string | null;
  readonly authenticated: boolean;
  readonly subject: string | null;
  readonly scopes: readonly string[];
}

export interface ResolveProviderIdentityParams {
  readonly authorizationHeader?: string | undefined;
  readonly providerIdHint?: string | undefined;
}

export interface ProviderIdentityPort {
  resolveIdentity(params: ResolveProviderIdentityParams): Promise<ProviderIdentity>;
}
