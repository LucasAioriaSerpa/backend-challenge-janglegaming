import type {
  ProviderIdentity,
  ProviderIdentityPort,
  ResolveProviderIdentityParams,
} from '../../application/ports/provider-identity.port';

/**
 * Implementação no-op explícita de ProviderIdentityPort.
 *
 * Ponto de extensão planejado para produção (Keycloak / OIDC):
 * 1. Extrair Bearer token de `authorizationHeader`;
 * 2. Validar assinatura RS256/ES256 via JWKS do realm (`iss`, `aud`, `exp`);
 * 3. Mapear a claim `azp` ou `provider_id` para `ProviderIdentity.providerId`;
 * 4. Permitir que o ProviderAuthGuard rejeite tokens inválidos (401) e
 *    divergência entre o `providerId` do token e o do payload/rota (403).
 */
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
