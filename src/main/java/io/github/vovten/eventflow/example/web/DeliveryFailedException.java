package io.github.vovten.eventflow.example.web;

/**
 * Raised when a publish future completed but delivery did not reach all
 * destinations. A failed {@code SendResults} is not an exception in the
 * library, so web endpoints must inspect it explicitly.
 */
public class DeliveryFailedException extends RuntimeException {

    private final boolean partial;

    public DeliveryFailedException(boolean partial, String details) {
        super(details);
        this.partial = partial;
    }

    /**
     * @return {@code true} when only some destinations received the event
     */
    public boolean isPartial() {
        return partial;
    }
}
