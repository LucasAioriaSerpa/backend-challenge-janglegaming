import type {
  ProviderIdentity,
  ProviderIdentityPort,
  ResolveProviderIdentityParams,
} from '../../application/ports/provider-identity.port';

export class NoopProviderIdentityAdapter implements ProviderIdentityPort {
  public async resolveIdentity(
    params: ResolveProviderIdentityParams,
  ): Promise<ProviderIdentity> {
    return {
      providerId: params.providerIdHint ?? null,
      authenticated: true,
      subject: 'noop-provider',
      scopes: ['wagering:read', 'wagering:write'],
    };
  }
}
