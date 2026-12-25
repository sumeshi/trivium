<script lang="ts">
  import { toast } from '../../utils/toast';
</script>

<div class="toast-region">
  {#if $toast}
    <div class={`toast ${$toast.tone}`} role="status">
      {$toast.message}
    </div>
  {/if}
</div>
